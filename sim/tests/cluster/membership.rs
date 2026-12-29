//! Nodes join the cluster map and keep up with it, a node with a wrong clock does not lead, and a
//! leader hands over before it stops and does not disturb the next one when it comes back.

mod lost_disks;

use std::{cell::RefCell, rc::Rc, sync::Arc, time::Duration};

use bytes::Bytes;
use turmoil::Sim;
use video_env::{Env, sim::SimDisk};
use video_rpc::{CheckIns, KnownMap, RemoteChunks};
use video_sim::CrashKind;
use video_types::{
    Change, CheckIn, CheckInAnswer, ChunkId, ClusterMap, CommandSet, Counters, Epoch,
    FailureDomain, FileKind, InstanceId, News, Node as MapNode, NodeChunks, NodeId, NodeState,
    Outcome, RequestId, StoreError, Timestamp, Upload, UploadId, Video, VideoFormat, VideoId,
    api::{ClusterStatus, Health},
};

use crate::{
    clients::{object, owner, title},
    faults::{Crash, Event, Fault},
    leases::{Number, Trouble},
    nodes::{CHUNK, Cluster, NODES, Node, Running, address},
};

const PATIENCE: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(20);
pub const FOREVER: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, Copy)]
pub enum Act {
    Kill(NodeId),
    Start(NodeId),
    /// It dies, and starts again at once with another one of its disks.
    ChangeDisk(NodeId, u32),
    /// It loses its disk once the random runs would allow that, and stays away for this long.
    LoseDisk(NodeId, Duration),
    /// Another machine starts with the same number.
    StartTwin(NodeId),
    /// It runs on, but for this long nothing reaches it, and nothing that it sends arrives.
    CutOff(NodeId, Duration),
    /// Like [`Act::CutOff`] for good, but it does not even refuse a connection.
    Freeze(NodeId),
    Thaw(NodeId),
    /// For this long, the two cannot reach each other.
    CutLink(NodeId, NodeId, Duration),
    Worker(Number, Trouble),
}

/// Lets a test act on what it sees, unlike the faults of a run, which have fixed times.
pub struct Script {
    pub nodes: Vec<Rc<Node>>,
    twin: RefCell<Option<Rc<Node>>>,
    acts: RefCell<Vec<Act>>,
    pub env: Env,
}

fn play(seed: u64, test: impl AsyncFnOnce(Rc<Script>) + 'static) {
    play_with(seed, |sim| Cluster::start(sim, seed, None), test);
}

pub fn play_with(
    seed: u64,
    start: impl FnOnce(&mut Sim<'_>) -> Cluster,
    test: impl AsyncFnOnce(Rc<Script>) + 'static,
) {
    let mut sim = video_sim::builder(seed)
        .simulation_duration(FOREVER)
        .build();
    let mut cluster = start(&mut sim);
    let script = Rc::new(Script::new(&cluster, seed));
    let playing = Rc::clone(&script);
    sim.client("test", async move {
        test(playing).await;
        Ok(())
    });
    script.run(&mut sim, &mut cluster, seed);
}

impl Script {
    fn new(cluster: &Cluster, seed: u64) -> Self {
        Self {
            nodes: cluster.nodes.clone(),
            twin: RefCell::default(),
            acts: RefCell::default(),
            env: Env::simulated(!seed, SimDisk::new()),
        }
    }

    fn run(&self, sim: &mut Sim<'_>, cluster: &mut Cluster, seed: u64) {
        while !sim.step().unwrap() {
            cluster.watch(sim);
            for act in self.acts.take() {
                self.carry_out(act, sim, cluster, seed);
            }
        }
    }

    fn carry_out(&self, act: Act, sim: &mut Sim<'_>, cluster: &mut Cluster, seed: u64) {
        let crash = |down| Crash {
            kind: CrashKind::Kill,
            down,
        };
        let event = match act {
            Act::Kill(node) => Event::Crash {
                node,
                crash: crash(FOREVER),
            },
            Act::Start(node) => Event::Crash {
                node,
                crash: crash(Duration::ZERO),
            },
            Act::ChangeDisk(node, disk) => Event::ChangeDisk {
                node,
                disk,
                crash: crash(Duration::ZERO),
            },
            Act::LoseDisk(node, down) => {
                let event = Event::ChangeDisk {
                    node,
                    disk: 1,
                    crash: crash(down),
                };
                if !cluster.can_bear(sim, &event) {
                    self.act(act);
                    return;
                }
                event
            }
            Act::CutOff(node, lasts) => Event::Split {
                links: cluster.links_of(node),
                lasts,
            },
            Act::CutLink(one, other, lasts) => Event::Split {
                links: vec![(one, other), (other, one)],
                lasts,
            },
            Act::Freeze(node) => {
                cluster.freeze(sim, node);
                return;
            }
            Act::Thaw(node) => {
                cluster.thaw(sim, node);
                return;
            }
            Act::Worker(number, trouble) => {
                let workers = cluster.workers.as_mut().unwrap();
                workers.inject(sim, &cluster.nodes, number, trouble);
                return;
            }
            Act::StartTwin(node) => {
                self.twin
                    .replace(Some(Cluster::start_twin(sim, seed, node)));
                return;
            }
        };
        let at = sim.elapsed();
        cluster.inject(sim, &Fault { at, event });
    }

    pub fn act(&self, act: Act) {
        self.acts.borrow_mut().push(act);
    }

    pub fn node(&self, id: NodeId) -> &Node {
        self.nodes.iter().find(|node| node.id == id).unwrap()
    }

    fn request(&self) -> RequestId {
        RequestId::from_bytes(self.env.random_bytes())
    }

    pub async fn until<T>(&self, goal: &str, mut done: impl AsyncFnMut() -> Option<T>) -> T {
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

    pub async fn leader(&self) -> NodeId {
        self.until("a node leads", async || {
            for node in &self.nodes {
                if node.ask(async |node| node.leads()).await == Some(true) {
                    return Some(node.id);
                }
            }
            None
        })
        .await
    }

    /// Waits until these nodes know the same map, and that it has `size` nodes.
    pub async fn map(&self, nodes: &[NodeId], size: usize) -> ClusterMap {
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

    pub async fn propose(&self, node: NodeId, change: Change) -> Outcome {
        self.until("a change is accepted", async || {
            self.try_propose(node, change.clone()).await.ok()
        })
        .await
    }

    pub async fn open_upload(&self, node: NodeId) -> Upload {
        match self.propose(node, Change::OpenUpload).await {
            Outcome::UploadOpened(upload) => upload,
            other => panic!("{other:?}"),
        }
    }

    pub async fn commit(&self, node: NodeId, upload_id: UploadId) -> VideoId {
        match self.propose(node, new_video(upload_id)).await {
            Outcome::VideoCommitted(video) => video,
            other => panic!("{other:?}"),
        }
    }

    pub async fn try_commit(
        &self,
        node: NodeId,
        upload_id: UploadId,
    ) -> Result<Outcome, StoreError> {
        self.try_propose(node, new_video(upload_id)).await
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

    /// Asks as a gateway on that node does.
    pub async fn status(&self, node: NodeId) -> ClusterStatus {
        let asked = self.node(node).ask(async |node| node.group.status().await);
        asked.await.unwrap().unwrap()
    }

    async fn check_in(&self, node: NodeId, new: CheckIn) -> Option<CheckInAnswer> {
        let asked = self
            .node(node)
            .ask(async move |node| node.metadata().check_in(new).await.ok());
        asked.await?
    }

    /// The other metadata nodes.
    pub fn others(&self, than: NodeId) -> [NodeId; 2] {
        let others = NODES.into_iter().filter(|node| *node != than);
        others.collect::<Vec<_>>().try_into().unwrap()
    }
}

fn new_video(upload_id: UploadId) -> Change {
    Change::CommitVideo {
        upload_id,
        title: title(upload_id),
        name: "talk.mp4".into(),
        media_type: "video/mp4".into(),
        kind: FileKind::Video(VideoFormat::Mp4),
        object: object(upload_id),
        owner: Some(owner(upload_id)),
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
            state: NodeState::Up,
            commands: CommandSet::NEWEST,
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
            Some(CheckInAnswer::Accepted(News {
                newer_map: Some(map),
                ..
            })) => map,
            other => panic!("{other:?}"),
        });
        assert_ne!(newest[0], newest[1]);
        let map = script.map(&NODES, 5).await;
        assert_eq!(map.epoch, Epoch::new(5));
        assert!(newest.contains(&map));

        let status = script.status(leader).await;
        let chunks = status.nodes.iter().map(|node| {
            let last = node.last_check_in.unwrap();
            (node.id.get(), last.chunks)
        });
        assert_eq!(
            chunks.collect::<Vec<_>>(),
            [(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]
        );
    });
}

pub fn health_of(status: &ClusterStatus, id: NodeId) -> Health {
    let node = status.nodes.iter().find(|node| node.id == id);
    node.unwrap().health
}

/// Whoever asks 5 seconds after the kill or later has to hear of it. The panel asks once a second.
#[test]
fn every_gateway_soon_says_that_a_killed_node_does_not_respond() {
    let runs: Vec<_> = (1..=6)
        .flat_map(|seed| [0, 1, 2].map(|victim| (seed, victim)))
        .collect();
    video_sim::runs::on_every_core(&runs, |&(seed, victim)| {
        play(seed, async move |script| {
            script.map(&NODES, 3).await;
            let clock = &script.env.clock;
            clock.sleep(Duration::from_millis(3_000 + seed * 170)).await;
            let leader = script.leader().await;
            let [first, second] = script.others(leader);
            let killed = [leader, first, second][victim];
            for node in NODES {
                let status = script.status(node).await;
                assert_eq!(status.leader, Some(leader));
                for node in NODES {
                    assert_eq!(health_of(&status, node), Health::Responding);
                }
            }

            script.act(Act::Kill(killed));
            let start = clock.instant();
            let survivors = script.others(killed);
            let mut noticed = [None; 2];
            while noticed.contains(&None) {
                clock.sleep(Duration::from_millis(100)).await;
                for (gateway, noticed) in survivors.into_iter().zip(&mut noticed) {
                    let passed = clock.instant() - start;
                    let status = script.status(gateway).await;
                    for survivor in survivors {
                        let health = health_of(&status, survivor);
                        assert_ne!(health, Health::NotResponding, "{passed:?}");
                    }
                    if health_of(&status, killed) == Health::NotResponding {
                        noticed.get_or_insert(passed);
                    } else {
                        assert!(passed < Duration::from_secs(5), "{passed:?}");
                    }
                }
            }

            script.act(Act::Start(killed));
            script
                .until("all nodes respond again", async || {
                    let status = script.status(survivors[0]).await;
                    let mut nodes = status.nodes.iter();
                    let all = nodes.all(|node| node.health == Health::Responding);
                    all.then_some(())
                })
                .await;
        });
    });
}

#[test]
fn without_a_leader_a_node_shows_its_own_map_and_says_so() {
    for has_led in [false, true] {
        play(1, async move |script| {
            let map = script.map(&NODES, 3).await;
            let leader = script.leader().await;
            let [follower, _] = script.others(leader);
            let alone = if has_led { leader } else { follower };
            for other in script.others(alone) {
                script.act(Act::Kill(other));
            }
            let clock = &script.env.clock;
            if has_led {
                // Until then, it may not have noticed.
                clock.sleep(Duration::from_secs(1)).await;
            }
            for _ in 0..20 {
                clock.sleep(Duration::from_millis(500)).await;
                let start = clock.instant();
                let status = script.status(alone).await;
                assert!(clock.instant() - start <= Duration::from_secs(1));
                assert_eq!((status.epoch, status.leader), (map.epoch, None));
                let nodes = status.nodes.into_iter().map(|node| {
                    assert_eq!((node.health, node.last_check_in), (Health::Unknown, None));
                    (node.id, node.address)
                });
                let known = map.nodes.iter();
                let known = known.map(|(id, node)| (*id, node.address.clone()));
                assert!(nodes.eq(known));
            }
        });
    }
}

/// Unlike a killed leader, it does not refuse the questions of the others. They wait in vain.
#[test]
fn a_leader_that_is_cut_off_is_never_named_beside_the_next_one() {
    let seeds: Vec<_> = (1..=10).collect();
    video_sim::runs::on_every_core(&seeds, |&seed| {
        play(seed, async |script| {
            script.map(&NODES, 3).await;
            let old = script.leader().await;
            let [asked, _] = script.others(old);
            let clock = &script.env.clock;
            script.act(Act::CutOff(old, FOREVER));
            let mut next = None;
            for _ in 0..80 {
                clock.sleep(Duration::from_millis(100)).await;
                let start = clock.instant();
                let status = script.status(asked).await;
                let took = clock.instant() - start;
                assert!(took <= Duration::from_millis(1_001), "{took:?}");
                next = status.leader.filter(|leader| *leader != old);
                if next.is_some() {
                    assert_eq!(script.status(old).await.leader, None);
                }
            }
            assert!(next.is_some());
        });
    });
}

#[test]
fn a_leader_that_dies_at_once_takes_the_blame_itself() {
    let seeds: Vec<_> = (1..=40).collect();
    video_sim::runs::on_every_core(&seeds, |&seed| {
        play(seed, async move |script| {
            script.map(&NODES, 3).await;
            let clock = &script.env.clock;
            clock.sleep(Duration::from_secs(3)).await;
            let first = script.leader().await;
            script.act(Act::CutOff(first, Duration::from_secs(3)));
            let second = script
                .until("another node leads", async || {
                    for other in script.others(first) {
                        let leads = async |node: &Running| node.leads();
                        if script.node(other).ask(leads).await == Some(true) {
                            return Some(other);
                        }
                    }
                    None
                })
                .await;
            script.act(Act::Kill(second));
            let start = clock.instant();
            let [healthy, asked] = match script.others(second) {
                [one, other] if one == first => [one, other],
                [other, one] => [one, other],
            };
            loop {
                clock.sleep(Duration::from_millis(100)).await;
                let passed = clock.instant() - start;
                // Nobody can lead before the first one is back.
                assert!(passed < Duration::from_secs(12), "seed {seed}");
                let status = script.status(asked).await;
                let health = health_of(&status, healthy);
                assert_ne!(health, Health::NotResponding, "seed {seed}: {passed:?}");
                if health_of(&status, second) == Health::NotResponding {
                    break;
                }
            }
        });
    });
}

#[test]
fn the_status_shows_how_far_a_clock_is_off() {
    play(1, async |script| {
        script.map(&NODES, 3).await;
        let leader = script.leader().await;
        let [wrong, right] = script.others(leader);
        script.node(wrong).set_clock(-2);
        script.env.clock.sleep(Duration::from_secs(2)).await;
        let status = script.status(right).await;
        for node in &status.nodes {
            let hours = if node.id == wrong { -2 } else { 0 };
            let ahead = node.last_check_in.unwrap().clock_ahead_millis;
            let off = ahead.abs_diff(hours * 60 * 60 * 1_000);
            assert!(off < 100, "{node:?}");
        }
    });
}

#[test]
fn another_instance_cannot_take_the_number_of_a_dead_node_or_pass_for_it() {
    play(1, async |script| {
        let map = script.map(&NODES, 3).await;
        let leader = script.leader().await;
        let [other, dead] = script.others(leader);
        script.act(Act::Kill(dead));
        for _ in 0..6 {
            let answer = script.check_in(leader, joining(dead.get(), 9)).await;
            let known = map.nodes[&dead].instance_id;
            assert_eq!(answer, Some(CheckInAnswer::NumberTaken(known)));
            script.env.clock.sleep(Duration::from_secs(1)).await;
        }
        let status = script.status(other).await;
        assert_eq!(health_of(&status, dead), Health::NotResponding);
        assert_eq!(script.map(&[leader, other], 3).await, map);
    });
}

/// Whatever the leader still managed to do, the new node is on the map once.
#[test]
fn a_leader_that_dies_while_it_adds_a_node_adds_it_once() {
    let delays: Vec<u64> = (0..=60).step_by(4).collect();
    video_sim::runs::on_every_core(&delays, |&delay| {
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
                        if let Some(CheckInAnswer::Accepted(News {
                            newer_map: Some(map),
                            ..
                        })) = answer
                        {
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
                    let state = async |node: &Running| node.metadata().state();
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
    video_sim::runs::on_every_core(&runs, |&(hours, seed)| {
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

/// Raft waits longer than this before it elects a leader that nobody asked for.
const SHORTER_THAN_AN_ELECTION: Duration = Duration::from_millis(500);
const A_FEW_TICKS: Duration = Duration::from_millis(5);

/// Asks the leader to hand over. Returns how long that took it.
async fn hand_over(script: &Script, leader: NodeId) -> Duration {
    let start = script.env.clock.instant();
    let node = script.node(leader);
    let asked = node.ask(async |node| node.metadata().hand_over().await);
    asked.await.unwrap();
    script.env.clock.instant() - start
}

#[test]
fn a_leader_hands_over_sooner_than_the_others_would_elect_one() {
    let seeds: Vec<_> = (0..20).collect();
    video_sim::runs::on_every_core(&seeds, |&seed| {
        play(seed, async |script| {
            script.map(&NODES, 3).await;
            let leader = script.leader().await;
            let [follower, _] = script.others(leader);
            assert!(hand_over(&script, follower).await < A_FEW_TICKS);
            assert_eq!(script.leader().await, leader);

            let took = hand_over(&script, leader).await;
            assert!(took < SHORTER_THAN_AN_ELECTION, "{took:?}");
            assert_ne!(script.leader().await, leader);
            script.act(Act::Kill(leader));
            let upload = script.open_upload(follower).await;
            let found = script.find_upload(follower, upload.id).await;
            assert_eq!(found.unwrap(), Some(upload));
        });
    });
}

/// One of the two followers is the one that was asked to take over.
#[test]
fn a_group_goes_on_if_a_follower_dies_during_a_hand_over() {
    let moments = (0..80).step_by(5).map(Duration::from_millis);
    let runs: Vec<_> = moments
        .flat_map(|moment| [0, 1].map(|victim| (moment, victim)))
        .collect();
    video_sim::runs::on_every_core(&runs, |&(moment, victim)| {
        play(1, async move |script| {
            script.map(&NODES, 3).await;
            let leader = script.leader().await;
            let before = script.open_upload(leader).await;
            let killed = script.others(leader)[victim];
            let kill = async {
                script.env.clock.sleep(moment).await;
                script.act(Act::Kill(killed));
            };
            let (took, ()) = tokio::join!(hand_over(&script, leader), kill);
            assert!(took < Duration::from_millis(1_100), "{took:?}");

            for node in script.others(killed) {
                script.open_upload(node).await;
                let found = script.find_upload(node, before.id).await;
                assert_eq!(found.unwrap().as_ref(), Some(&before));
            }
        });
    });
}

#[test]
fn a_leader_that_nobody_answers_waits_for_no_successor() {
    play(1, async |script| {
        script.map(&NODES, 3).await;
        let leader = script.leader().await;
        for other in script.others(leader) {
            script.act(Act::Kill(other));
        }
        let clock = &script.env.clock;
        clock.sleep(Duration::from_millis(700)).await;
        assert!(hand_over(&script, leader).await < A_FEW_TICKS);
    });
}

/// Kills the leader and waits until another node leads.
async fn replace_leader(script: &Script) -> [NodeId; 2] {
    script.map(&NODES, 3).await;
    let old = script.leader().await;
    script.act(Act::Kill(old));
    script.env.clock.sleep(POLL).await;
    let new = script.leader().await;
    script.open_upload(new).await;
    [old, new]
}

#[test]
fn a_killed_leader_that_comes_back_leaves_the_next_one_alone() {
    let seeds: Vec<_> = (0..100).collect();
    video_sim::runs::on_every_core(&seeds, |&seed| {
        play(seed, async |script| {
            let [old, new] = replace_leader(&script).await;
            script.act(Act::Start(old));
            let clock = &script.env.clock;
            let start = clock.instant();
            while clock.instant() - start < Duration::from_secs(3) {
                let leads = script.node(new).ask(async |node| node.leads());
                let (leads, passed) = (leads.await, clock.instant() - start);
                assert_eq!(leads, Some(true), "after {passed:?}");
                clock.sleep(POLL).await;
            }
            script.map(&NODES, 3).await;
        });
    });
}

#[test]
fn a_group_goes_on_if_the_next_leader_dies_as_the_old_one_comes_back() {
    let moments = (0..1_000).step_by(50).map(Duration::from_millis);
    let runs: Vec<_> = moments.zip(0..).collect();
    video_sim::runs::on_every_core(&runs, |&(moment, seed)| {
        play(seed, async move |script| {
            let [old, new] = replace_leader(&script).await;
            let before = script.open_upload(new).await;
            script.act(Act::Start(old));
            let clock = &script.env.clock;
            clock.sleep(moment).await;
            script.act(Act::Kill(new));

            let start = clock.instant();
            let [_, other] = script.others(new);
            script.open_upload(other).await;
            let paused = clock.instant() - start;
            assert!(paused < Duration::from_secs(3), "{paused:?}");
            for node in script.others(new) {
                let found = script.find_upload(node, before.id).await;
                assert_eq!(found.unwrap().as_ref(), Some(&before));
            }
        });
    });
}
