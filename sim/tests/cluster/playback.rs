//! A client watches a video through one node while the others fail.

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use http_body_util::BodyExt;
use hyper::{
    Method, Response, StatusCode,
    body::{Bytes, Incoming},
};
use reel_env::{Env, sim::SimDisk};
use reel_sim::{CrashKind, runs, trace};
use reel_types::{
    ChunkId, NodeId, UploadId, VideoId,
    api::{OpenedUpload, StoredPart, VideoInfo},
};
use serde::de::DeserializeOwned;
use turmoil::Sim;

use crate::{
    faults::{Crash, Event, Fault},
    gateway::{PART, Proposals},
    nodes::{Cluster, NODES, Node, Running, host},
    uploads::{FOREVER, Putter, all_joined, file},
};

/// Large, so that a video does not fit into the buffers between a node and its client.
const LARGE_PART: u32 = 100_000;
const PARTS: usize = 60;
/// How long a player takes for one part. With large ones, that makes 16 Mbit/s.
const PART_TIME: Duration = Duration::from_millis(50);
/// Enough to wait for one slow node and then read from another. The outline allows 12 seconds,
/// which is what a player keeps in its buffer.
const LONGEST_GAP: Duration = Duration::from_millis(400);

#[derive(Debug, Clone, Copy)]
enum Failure {
    Crash(CrashKind),
    /// It runs on, but nothing reaches it any more.
    CutOff,
    /// Every message to or from it can take 3 seconds.
    Slow,
}

#[derive(Debug)]
struct Watching {
    seed: u64,
    part_size: u32,
    victims: Vec<NodeId>,
    failure: Failure,
    /// Counted from the start of the playback.
    after: Duration,
}

impl Failure {
    fn events(self, node: NodeId) -> Vec<Event> {
        let lasts = FOREVER;
        let others = NODES.into_iter().filter(|other| *other != node);
        match self {
            Self::Crash(kind) => {
                let crash = Crash { kind, down: lasts };
                vec![Event::Crash { node, crash }]
            }
            Self::CutOff => {
                let links = others.flat_map(|other| [(node, other), (other, node)]);
                let links = links.collect();
                vec![Event::Split { links, lasts }]
            }
            Self::Slow => {
                let slow = |other| Event::Delay {
                    nodes: (node, other),
                    up_to: Duration::from_secs(3),
                    lasts,
                };
                others.map(slow).collect()
            }
        }
    }
}

impl Putter {
    /// Watches the video at a steady speed, and returns the longest time without any data.
    async fn watch(&self, video: &VideoInfo, data: &[u8], part_size: u32) -> Duration {
        let path = format!("/v1/videos/{}/original", video.id);
        let mut answer = self.send(Method::GET, &path, Bytes::new()).await;
        assert_eq!(answer.status(), StatusCode::OK);
        let (mut longest, mut received, mut played) = (Duration::ZERO, Vec::new(), 0);
        while received.len() < data.len() {
            let start = self.env.clock.instant();
            let frame = answer.frame().await.unwrap().unwrap();
            longest = longest.max(self.env.clock.instant() - start);
            received.extend(frame.into_data().unwrap());
            while received.len() - played >= part_size as usize {
                played += part_size as usize;
                self.env.clock.sleep(PART_TIME).await;
            }
        }
        assert!(received == data);
        longest
    }
}

/// Returns the longest time that the client had to wait for data.
fn watch(watching: &Watching) -> Duration {
    let mut sim = reel_sim::builder(watching.seed)
        .tcp_capacity(4)
        .simulation_duration(Duration::from_secs(60))
        .build();
    let (seed, part_size) = (watching.seed, watching.part_size);
    let proposals = Proposals::default();
    let mut cluster = Cluster::start_with_gateways(&mut sim, seed, part_size, &proposals);
    let (started, gap) = (Rc::new(Cell::new(false)), Rc::new(Cell::new(None)));
    let (starting, output, nodes) = (Rc::clone(&started), Rc::clone(&gap), cluster.nodes.clone());
    let putter = Putter {
        env: Env::simulated(!seed, SimDisk::new()),
        gateway: NODES[0],
    };
    sim.client("cli", async move {
        all_joined(&nodes, &putter.env).await;
        let data = file(1, PARTS * part_size as usize);
        let video = putter.put(&data).await;
        // The last copies are written after the upload is complete.
        putter.env.clock.sleep(Duration::from_secs(1)).await;
        starting.set(true);
        output.set(Some(putter.watch(&video, &data, part_size).await));
        Ok(())
    });
    while !started.get() {
        sim.step().unwrap();
        cluster.watch(&mut sim);
    }
    let at = sim.elapsed() + watching.after;
    let mut failed = false;
    while !sim.step().unwrap() {
        cluster.watch(&mut sim);
        if !failed && sim.elapsed() >= at {
            failed = true;
            for victim in &watching.victims {
                for event in watching.failure.events(*victim) {
                    cluster.inject(&mut sim, &Fault { at, event });
                }
            }
        }
    }
    assert!(failed, "the video was over before anything failed");
    gap.get().unwrap()
}

const FAILURES: [Failure; 4] = [
    Failure::Crash(CrashKind::Kill),
    Failure::Crash(CrashKind::PowerCut),
    Failure::CutOff,
    Failure::Slow,
];

#[test]
fn a_video_plays_on_while_the_other_nodes_fail() {
    let [_, second, third] = NODES;
    let mut all = Vec::new();
    for failure in FAILURES {
        for victims in [vec![second], vec![third], vec![second, third]] {
            all.extend((0..2_000).step_by(250).map(|after| Watching {
                seed: after,
                part_size: LARGE_PART,
                victims: victims.clone(),
                failure,
                after: Duration::from_millis(after),
            }));
        }
    }
    let gaps = Mutex::new(Vec::new());
    runs::on_every_core(&all, |watching| {
        let gap = watch(watching);
        assert!(gap <= LONGEST_GAP, "{watching:?}: {gap:?}");
        gaps.lock().unwrap().push(gap);
    });
    let gaps = gaps.into_inner().unwrap();
    println!("the longest gap was {:?}", gaps.iter().max().unwrap());
}

#[test]
fn a_seed_always_gives_the_same_playback() {
    runs::on_every_core(&FAILURES, |failure| {
        let watching = Watching {
            seed: 3,
            // A trace has every byte of every message.
            part_size: PART,
            victims: vec![NODES[1]],
            failure: *failure,
            after: Duration::from_millis(300),
        };
        let [first, second] = [(); 2].map(|()| trace::of(|| watch(&watching)));
        let mut lines = first.iter().zip(&second);
        assert_eq!(lines.find(|(first, second)| first != second), None);
        assert_eq!(first.len(), second.len());
    });
}

/// Runs a client against three nodes, and kills those that it names.
fn play(seed: u64, test: impl AsyncFnOnce(Vec<Rc<Node>>, Putter, &RefCell<Vec<NodeId>>) + 'static) {
    let mut sim = reel_sim::builder(seed)
        .simulation_duration(Duration::from_secs(60))
        .build();
    let proposals = Proposals::default();
    let mut cluster = Cluster::start_with_gateways(&mut sim, seed, LARGE_PART, &proposals);
    let doomed = Rc::<RefCell<Vec<NodeId>>>::default();
    let (nodes, naming) = (cluster.nodes.clone(), Rc::clone(&doomed));
    let putter = Putter {
        env: Env::simulated(!seed, SimDisk::new()),
        gateway: NODES[0],
    };
    sim.client("cli", async move {
        all_joined(&nodes, &putter.env).await;
        test(nodes, putter, &naming).await;
        Ok(())
    });
    while !sim.step().unwrap() {
        cluster.watch(&mut sim);
        for node in doomed.take() {
            kill(&mut cluster, &mut sim, node);
        }
    }
}

fn kill(cluster: &mut Cluster, sim: &mut Sim<'_>, node: NodeId) {
    let (kind, down) = (CrashKind::Kill, FOREVER);
    cluster.crash(sim, &cluster.node(node), Crash { kind, down });
}

async fn json<T: DeserializeOwned>(answer: Response<Incoming>) -> T {
    let body = answer.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&body).unwrap()
}

async fn knows(node: &Node, upload: UploadId) -> bool {
    let knows = async move |node: &Running| {
        let state = node.metadata.state();
        state.upload(upload, state.now()).is_some()
    };
    node.ask(knows).await.unwrap()
}

/// The first messages about the upload are lost on their way to one node, so that node is behind
/// until it opens a new connection.
#[test]
fn a_gateway_that_is_behind_still_takes_the_first_part_of_an_upload() {
    let behind = Arc::new(AtomicUsize::new(0));
    let seeds: Vec<u64> = (0..20).collect();
    runs::on_every_core(&seeds, |seed| {
        let behind = Arc::clone(&behind);
        play(*seed, async move |nodes, mut putter, _| {
            let mut leader = None;
            for node in &nodes {
                if node.ask(async |node| node.metadata.leads()).await == Some(true) {
                    leader = Some(node.id);
                }
            }
            let Some(leader) = leader else { return };
            let follower = nodes.iter().find(|node| node.id != leader).unwrap();
            putter.gateway = leader;
            turmoil::partition_oneway(host(leader), host(follower.id));
            let opened = putter.send(Method::POST, "/v1/uploads", Bytes::new()).await;
            turmoil::repair_oneway(host(leader), host(follower.id));
            assert_eq!(opened.status(), StatusCode::CREATED);
            let upload = json::<OpenedUpload>(opened).await.id;

            putter.gateway = follower.id;
            let part = Bytes::from_static(b"the only part");
            let path = format!("/v1/uploads/{upload}/parts/0");
            let stored = putter.send(Method::PUT, &path, part.clone()).await;
            if !knows(follower, upload).await {
                assert_eq!(stored.status(), StatusCode::OK);
                assert_eq!(json::<StoredPart>(stored).await.hash, ChunkId::of(&part));
                behind.fetch_add(1, Ordering::Relaxed);
            }
        });
    });
    let behind = behind.load(Ordering::Relaxed);
    println!("{behind} nodes were behind");
    assert!(behind >= 10, "{behind}");
}

#[test]
fn a_gateway_that_is_alone_plays_what_it_has_and_does_not_say_that_the_rest_is_missing() {
    play(1, async |_, putter, doomed| {
        let data = file(1, PARTS * LARGE_PART as usize);
        let video = putter.put(&data).await;
        putter.env.clock.sleep(Duration::from_secs(1)).await;
        doomed.borrow_mut().extend(&NODES[1..]);
        putter.env.clock.sleep(Duration::from_secs(1)).await;

        let gap = putter.watch(&video, &data, LARGE_PART).await;
        assert!(gap <= LONGEST_GAP, "{gap:?}");
        let unknown = VideoId::from_bytes([9; 16]);
        let unknown_upload = UploadId::from_bytes([9; 16]);
        for (method, path) in [
            (Method::GET, format!("/v1/videos/{unknown}/original")),
            (Method::PUT, format!("/v1/uploads/{unknown_upload}/parts/0")),
        ] {
            let answer = putter
                .send(method, &path, Bytes::from_static(b"part"))
                .await;
            assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
        }
    });
}
