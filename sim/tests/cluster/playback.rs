//! A client watches or saves a video through one node while others fail, or that node itself.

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
    header::{ETAG, HeaderValue, IF_RANGE, RANGE},
};
use serde::de::DeserializeOwned;
use video_env::{Env, sim::SimDisk};
use video_sim::{CrashKind, runs, trace};
use video_types::{
    ChunkId, NodeId, UploadId, VideoId,
    api::{OpenedUpload, StoredPart, VideoInfo},
};

use crate::{
    faults::{Crash, Event, Fault},
    gateway::{HTTP_PORT, PART, Proposals},
    nodes::{Cluster, NODES, Node, Running, host},
    uploads::{FOREVER, Putter, all_joined, file, request},
};

/// Large, so that a video does not fit into the buffers between a node and its client.
const LARGE_PART: u32 = 100_000;
const PARTS: usize = 60;
/// How long a player takes for one part. With large ones, that makes 16 Mbit/s.
const PART_TIME: Duration = Duration::from_millis(50);
/// Enough to wait for one slow node and then read from another. The outline allows 12 seconds,
/// which is what a player keeps in its buffer.
const LONGEST_GAP: Duration = Duration::from_millis(400);

/// Both send the same bytes.
#[derive(Debug, Clone, Copy)]
enum Route {
    Original,
    Download,
}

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
    route: Route,
    part_size: u32,
    victims: Vec<NodeId>,
    failure: Failure,
    /// Counted from the start of the playback.
    after: Duration,
}

/// What a browser has of a file, and which version it is.
#[derive(Default)]
struct Saved {
    bytes: Vec<u8>,
    version: Option<HeaderValue>,
}

impl Route {
    fn path(self, video: &VideoInfo) -> String {
        let last = match self {
            Self::Original => "original",
            Self::Download => "download",
        };
        format!("/v1/videos/{}/{last}", video.id)
    }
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
    async fn watch(&self, path: &str, data: &[u8], part_size: u32) -> Duration {
        let mut answer = self.send(Method::GET, path, Bytes::new()).await;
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

    /// Goes on with a download as Chrome does. Once `end` bytes are there, all others are lost.
    /// Returns the open connection.
    async fn save(&self, path: &str, saved: &mut Saved, end: usize) -> Response<Incoming> {
        let start = saved.bytes.len();
        let mut request = request(Method::GET, path, Bytes::new());
        let mut expected = StatusCode::OK;
        if start > 0 {
            let version = saved.version.clone().unwrap();
            let range = format!("bytes={start}-").parse().unwrap();
            request
                .headers_mut()
                .extend([(RANGE, range), (IF_RANGE, version)]);
            expected = StatusCode::PARTIAL_CONTENT;
        }
        let mut answer = self.exchange(HTTP_PORT, request).await.unwrap();
        assert_eq!(answer.status(), expected);
        let version = &answer.headers()[ETAG];
        let first_version = saved.version.get_or_insert_with(|| version.clone());
        assert_eq!(first_version, version);
        while saved.bytes.len() < end {
            let frame = answer.frame().await.unwrap().unwrap();
            saved.bytes.extend(frame.into_data().unwrap());
        }
        saved.bytes.truncate(end);
        answer
    }
}

/// Returns the longest time that the client had to wait for data.
fn watch(watching: &Watching) -> Duration {
    let mut sim = video_sim::builder(watching.seed)
        .tcp_capacity(4)
        .simulation_duration(Duration::from_secs(60))
        .build();
    let (seed, part_size, route) = (watching.seed, watching.part_size, watching.route);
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
        let path = route.path(&video);
        output.set(Some(putter.watch(&path, &data, part_size).await));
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
            let watching = |route, after| Watching {
                seed: after,
                route,
                part_size: LARGE_PART,
                victims: victims.clone(),
                failure,
                after: Duration::from_millis(after),
            };
            let times = (0..2_000).step_by(250);
            all.extend(times.map(|after| watching(Route::Original, after)));
            all.push(watching(Route::Download, 1_000));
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
            route: Route::Original,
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

/// Nodes that have to die now, and how.
type Doomed = RefCell<Vec<(NodeId, CrashKind)>>;

/// Runs a client against three nodes, and lets those die that it names.
fn play(seed: u64, test: impl AsyncFnOnce(Vec<Rc<Node>>, Putter, &Doomed) + 'static) {
    let mut sim = video_sim::builder(seed)
        .simulation_duration(Duration::from_secs(60))
        .build();
    let proposals = Proposals::default();
    let mut cluster = Cluster::start_with_gateways(&mut sim, seed, LARGE_PART, &proposals);
    let doomed = Rc::<Doomed>::default();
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
        for (node, kind) in doomed.take() {
            let down = FOREVER;
            cluster.crash(&mut sim, &cluster.node(node), Crash { kind, down });
        }
    }
}

async fn leader(nodes: &[Rc<Node>]) -> Option<NodeId> {
    for node in nodes {
        if node.ask(async |node| node.leads()).await == Some(true) {
            return Some(node.id);
        }
    }
    None
}

async fn json<T: DeserializeOwned>(answer: Response<Incoming>) -> T {
    let body = answer.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&body).unwrap()
}

async fn knows(node: &Node, upload: UploadId) -> bool {
    let knows = async move |node: &Running| {
        let state = node.metadata().state();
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
            let Some(leader) = leader(&nodes).await else {
                return;
            };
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
        let others = NODES[1..].iter().map(|node| (*node, CrashKind::Kill));
        doomed.borrow_mut().extend(others);
        putter.env.clock.sleep(Duration::from_secs(1)).await;

        let path = Route::Original.path(&video);
        let gap = putter.watch(&path, &data, LARGE_PART).await;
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

/// A file whose last part is short.
const SAVED: usize = LARGE_PART as usize * 20 - 300;

/// How a download breaks off.
#[derive(Debug, Clone, Copy)]
struct Break {
    /// How many bytes the browser has by then.
    at: usize,
    kind: CrashKind,
    /// Whether the gateway is the leader.
    leads: bool,
}

/// The other gateway gets the request before anybody has noticed the loss.
#[test]
fn a_download_goes_on_at_another_gateway_when_its_own_dies() {
    let part = LARGE_PART as usize;
    let mut breaks = Vec::new();
    for at in [0, 1, part / 2, part * 10, SAVED - 1] {
        for kind in [CrashKind::Kill, CrashKind::PowerCut] {
            breaks.extend([true, false].map(|leads| Break { at, kind, leads }));
        }
    }
    runs::on_every_core(&breaks, |broken| {
        let Break { at, kind, leads } = *broken;
        play(at as u64, async move |nodes, mut putter, doomed| {
            let data = file(1, SAVED);
            let video = putter.put(&data).await;
            // The last copies are written after the upload is complete.
            putter.env.clock.sleep(Duration::from_secs(1)).await;
            let leader = leader(&nodes).await;
            let is_first = |node: &&Rc<Node>| (Some(node.id) == leader) == leads;
            let first = nodes.iter().find(is_first).unwrap();
            let next = nodes.iter().find(|node| node.id != first.id).unwrap();

            let path = Route::Download.path(&video);
            let mut saved = Saved::default();
            putter.gateway = first.id;
            let open = putter.save(&path, &mut saved, at).await;
            doomed.borrow_mut().push((first.id, kind));
            putter.env.clock.sleep(Duration::from_millis(20)).await;
            assert_eq!(first.ask(async |_| ()).await, None);
            drop(open);

            putter.gateway = next.id;
            putter.save(&path, &mut saved, SAVED).await;
            assert!(saved.bytes == data);
        });
    });
}
