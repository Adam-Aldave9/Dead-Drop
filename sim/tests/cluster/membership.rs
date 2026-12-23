//! Nodes join the cluster map and keep up with it, and a node with a wrong clock does not lead.

use std::{cell::RefCell, rc::Rc, sync::Arc, time::Duration};

use bytes::Bytes;
use reel_env::{Env, sim::SimDisk};
use reel_rpc::{CheckIns, KnownMap, RemoteChunks};
use reel_sim::CrashKind;
use reel_types::{
    Change, CheckIn, CheckInAnswer, ChunkId, Chunks, ClusterMap, Counters, Epoch, FailureDomain,
    InstanceId, Metadata, Node as MapNode, NodeId, Outcome, RequestId, StoreError, Timestamp,
    Upload, UploadId, Video, VideoId,
};

use crate::{
    clients::{object, title},
    faults::Crash,
    nodes::{CHUNK, Cluster, NODES, Node, Running, address},
};

const PATIENCE: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(20);
const FOREVER: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, Copy)]
enum Act {
    Kill(NodeId),
    Start(NodeId),
}

/// Lets a test act on what it sees, unlike the faults of a run, which have fixed times.
struct Script {
    nodes: Vec<Rc<Node>>,
    acts: RefCell<Vec<Act>>,
    env: Env,
}

fn play(seed: u64, test: impl AsyncFnOnce(Rc<Script>) + 'static) {
    let mut sim = reel_sim::builder(seed).simulation_duration(FOREVER).build();
    let mut cluster = Cluster::start(&mut sim, seed, None);
    let script = Rc::new(Script {
        nodes: cluster.nodes.clone(),
        acts: RefCell::default(),
        env: Env::simulated(!seed, SimDisk::new()),
    });
    let playing = Rc::clone(&script);
    sim.client("test", async move {
        test(playing).await;
        Ok(())
    });
    while !sim.step().unwrap() {
        cluster.watch(&mut sim);
        for act in script.acts.take() {
            let (node, down) = match act {
                Act::Kill(node) => (node, FOREVER),
                Act::Start(node) => (node, Duration::ZERO),
            };
            let kind = CrashKind::Kill;
            cluster.crash(&mut sim, &cluster.node(node), Crash { kind, down });
        }
    }
}

impl Script {
    fn act(&self, act: Act) {
        self.acts.borrow_mut().push(act);
    }

    fn node(&self, id: NodeId) -> &Node {
        self.nodes.iter().find(|node| node.id == id).unwrap()
    }

    fn request(&self) -> RequestId {
        RequestId::from_bytes(self.env.random_bytes())
    }

    async fn until<T>(&self, goal: &str, mut done: impl AsyncFnMut() -> Option<T>) -> T {
        let waiting = async {
            loop {
                if let Some(result) = done().await {
                    return result;
                }
                self.env.clock.sleep(POLL).await;
            }
        };
        let waited = self.env.timeout(PATIENCE, waiting).await;
        waited.unwrap_or_else(|_| panic!("waited too long until {goal}"))
    }

    async fn leader(&self) -> NodeId {
        self.until("a node leads", async || {
            for node in &self.nodes {
                if node.ask(async |node| node.metadata.leads()).await == Some(true) {
                    return Some(node.id);
                }
            }
            None
        })
        .await
    }

    /// Waits until these nodes know the same map, and that it has `size` nodes.
    async fn map(&self, nodes: &[NodeId], size: usize) -> ClusterMap {
        self.until("the nodes know the same map", async || {
            let mut maps = Vec::new();
            for node in nodes {
                let known = async |node: &Running| node.map.current();
                maps.push(self.node(*node).ask(known).await?);
            }
            let same = maps.iter().all(|map| *map == maps[0]);
            (same && maps[0].nodes.len() == size).then(|| ClusterMap::clone(&maps[0]))
        })
        .await
    }

    async fn try_propose(&self, node: NodeId, change: Change) -> Result<Outcome, StoreError> {
        let request = self.request();
        let asked = self
            .node(node)
            .ask(async move |node| node.group.propose(request, change).await);
        asked.await.unwrap()
    }

    async fn propose(&self, node: NodeId, change: Change) -> Outcome {
        self.until("a change is accepted", async || {
            self.try_propose(node, change.clone()).await.ok()
        })
        .await
    }

    async fn open_upload(&self, node: NodeId) -> Upload {
        match self.propose(node, Change::OpenUpload).await {
            Outcome::UploadOpened(upload) => upload,
            other => panic!("{other:?}"),
        }
    }

    async fn commit(&self, node: NodeId, upload_id: UploadId) -> VideoId {
        let change = Change::CommitVideo {
            upload_id,
            title: title(upload_id),
            media_type: "video/mp4".into(),
            object: object(upload_id),
        };
        match self.propose(node, change).await {
            Outcome::VideoCommitted(video) => video,
            other => panic!("{other:?}"),
        }
    }

    async fn find_upload(&self, node: NodeId, id: UploadId) -> Result<Option<Upload>, StoreError> {
        let asked = self
            .node(node)
            .ask(async move |node| node.group.upload(id).await);
        asked.await.unwrap()
    }

    async fn find_video(&self, node: NodeId, id: VideoId) -> Option<Video> {
        let asked = self
            .node(node)
            .ask(async move |node| node.group.video(id).await);
        asked.await.unwrap().unwrap().map(|video| (*video).clone())
    }

    async fn check_in(&self, node: NodeId, new: CheckIn) -> Option<CheckInAnswer> {
        let asked = self
            .node(node)
            .ask(async move |node| node.metadata.check_in(new).await.ok());
        asked.await?
    }

    fn others(&self, than: NodeId) -> [NodeId; 2] {
        let others = NODES.into_iter().filter(|node| *node != than);
        others.collect::<Vec<_>>().try_into().unwrap()
    }
}

/// A check-in of a node that does not run in the simulation.
fn joining(number: u64, instance: u8) -> CheckIn {
    let node_id = NodeId::new(number);
    CheckIn {
        node_id,
        node: MapNode {
            instance_id: InstanceId::from_bytes([instance; 16]),
            address: address(node_id),
            capacity: 1,
            failure_domain: FailureDomain::new(format!("domain-{number}")),
        },
        epoch: Epoch::default(),
        time: Timestamp::default(),
        counters: Counters {
            chunks: number,
            ..Counters::default()
        },
    }
}

#[test]
fn every_node_gets_on_the_map_and_learns_the_same_one() {
    play(1, async |script| {
        let map = script.map(&NODES, 3).await;
        assert_eq!(map.epoch, Epoch::new(3));
        for (node_id, node) in &map.nodes {
            assert_eq!(node.address, address(*node_id));
        }
    });
}

#[test]
fn two_nodes_that_join_at_the_same_moment_are_both_added() {
    play(1, async |script| {
        script.map(&NODES, 3).await;
        let leader = script.leader().await;
        let (fourth, fifth) = tokio::join!(
            script.check_in(leader, joining(4, 4)),
            script.check_in(leader, joining(5, 5)),
        );
        let newest = [fourth, fifth].map(|answer| match answer {
            Some(CheckInAnswer::NewerMap(map)) => map,
            other => panic!("{other:?}"),
        });
        assert_ne!(newest[0], newest[1]);
        let map = script.map(&NODES, 5).await;
        assert_eq!(map.epoch, Epoch::new(5));
        assert!(newest.contains(&map));

        let last = script
            .node(leader)
            .ask(async |node| node.metadata.last_check_ins())
            .await
            .unwrap();
        assert_eq!(last.len(), 5);
        assert_eq!(last[&NodeId::new(4)].check_in, joining(4, 4));
    });
}

#[test]
fn a_known_number_with_another_instance_is_refused() {
    play(1, async |script| {
        let map = script.map(&NODES, 3).await;
        let known = map.nodes[&NODES[2]].instance_id;
        let leader = script.leader().await;
        let answer = script.check_in(leader, joining(3, 9)).await;
        assert_eq!(answer, Some(CheckInAnswer::NumberTaken(known)));
        script.env.clock.sleep(Duration::from_secs(3)).await;
        assert_eq!(script.map(&NODES, 3).await, map);
    });
}

/// Whatever the leader still managed to do, the new node is on the map once.
#[test]
fn a_leader_that_dies_while_it_adds_a_node_adds_it_once() {
    let delays: Vec<u64> = (0..=60).step_by(4).collect();
    reel_sim::runs::on_every_core(&delays, |&delay| {
        play(delay, async move |script| {
            script.map(&NODES, 3).await;
            let leader = script.leader().await;
            let dying = Rc::clone(&script);
            let first = tokio::task::spawn_local(async move {
                dying.check_in(leader, joining(4, 4)).await;
            });
            let clock = &script.env.clock;
            clock.sleep(Duration::from_millis(delay)).await;
            script.act(Act::Kill(leader));
            first.await.unwrap();

            let survivors = script.others(leader);
            script
                .until("a survivor has the new node", async || {
                    for survivor in survivors {
                        let answer = script.check_in(survivor, joining(4, 4)).await;
                        if let Some(CheckInAnswer::NewerMap(map)) = answer {
                            return map.nodes.contains_key(&NodeId::new(4)).then_some(());
                        }
                    }
                    None
                })
                .await;
            script.act(Act::Start(leader));
            let map = script.map(&NODES, 4).await;
            assert_eq!(map.epoch, Epoch::new(4), "killed after {delay} ms");
        });
    });
}

#[test]
fn a_node_that_restarts_without_a_leader_still_serves_reads() {
    play(1, async |script| {
        let map = script.map(&NODES, 3).await;
        let upload = script.open_upload(NODES[0]).await;
        let video = script.commit(NODES[0], upload.id).await;
        for node in NODES {
            script
                .until("the node has the video itself", async || {
                    let state = async |node: &Running| node.metadata.state();
                    script.node(node).ask(state).await?.video(video)
                })
                .await;
        }
        for node in NODES {
            script.act(Act::Kill(node));
        }
        script.env.clock.sleep(Duration::from_secs(1)).await;
        let alone = NODES[1];
        script.act(Act::Start(alone));
        assert_eq!(script.map(&[alone], 3).await, map);
        assert_eq!(script.find_video(alone, video).await.unwrap().id, video);

        // This caller has heard of a newer map, which the node cannot fetch.
        let newer = Arc::new(KnownMap::new(script.env.clone()));
        let epoch = map.epoch.next();
        newer.learn(ClusterMap { epoch, ..map });
        let chunks = RemoteChunks::new(script.env.clone(), &address(alone), newer).unwrap();
        let id = ChunkId::of(CHUNK);
        assert_eq!(chunks.get(id).await.unwrap(), CHUNK);
        let refused = chunks.put(id, Bytes::from_static(CHUNK)).await;
        assert!(
            matches!(refused, Err(StoreError::Unavailable(_))),
            "{refused:?}"
        );
    });
}

/// One node is away while the others go on, so it cannot win the election that follows.
#[test]
fn a_node_with_a_wrong_clock_does_not_lead_and_ends_no_upload() {
    let runs: Vec<_> = [-13, 13]
        .into_iter()
        .flat_map(|hours| (1..=4).map(move |seed| (hours, seed)))
        .collect();
    reel_sim::runs::on_every_core(&runs, |&(hours, seed)| {
        play(seed, async move |script| {
            elect_a_wrong_clock(&script, hours).await
        });
    });
}

async fn elect_a_wrong_clock(script: &Script, hours: i64) {
    script.map(&NODES, 3).await;
    let right = script.leader().await;
    let [wrong, away] = script.others(right);
    script.node(wrong).set_clock(hours);
    script.act(Act::Kill(away));
    let upload = script.open_upload(right).await;
    let video = script.commit(right, upload.id).await;
    let open = script.open_upload(right).await;
    script.act(Act::Kill(right));
    script.act(Act::Start(away));
    script.env.clock.sleep(POLL).await;
    assert_eq!(script.leader().await, wrong);

    // Only one other node is up. Nobody can tell which of the two clocks is right.
    for _ in 0..10 {
        for node in [wrong, away] {
            let refused = script.try_propose(node, Change::OpenUpload).await;
            assert!(
                matches!(refused, Err(StoreError::Unavailable(_))),
                "{refused:?}"
            );
            match script.find_upload(node, open.id).await {
                Ok(found) => assert_eq!(found.as_ref(), Some(&open)),
                Err(error) => assert!(matches!(error, StoreError::Unavailable(_)), "{error:?}"),
            }
        }
        script.env.clock.sleep(Duration::from_millis(500)).await;
    }
    assert!(script.find_video(wrong, video).await.is_some());

    script.act(Act::Start(right));
    script
        .until("a node with a right clock leads", async || {
            (script.leader().await != wrong).then_some(())
        })
        .await;
    for node in NODES {
        let found = script
            .until("the node finds the upload", async || {
                script.find_upload(node, open.id).await.ok()
            })
            .await;
        assert_eq!(found.as_ref(), Some(&open));
    }
    let late = script.commit(away, open.id).await;
    let next = script.open_upload(wrong).await;
    let twelve_hours = Duration::from_secs(12 * 60 * 60);
    let apart = next.deadline.abs_diff(open.deadline);
    assert!(
        apart < Duration::from_secs(60),
        "{apart:?} of {twelve_hours:?}"
    );
    script.map(&NODES, 3).await;
    assert!(script.find_video(right, late).await.is_some());
}
