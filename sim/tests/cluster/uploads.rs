//! The real `video put` uploads videos through one node while any of them can fail.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    path::Path,
    rc::Rc,
    sync::{
        Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    client::conn::http1,
    header::HOST,
};
use hyper_util::rt::TokioIo;
use turmoil::Sim;
use video_cli::PutError;
use video_env::{Env, sim::SimDisk};
use video_sim::{
    CrashKind,
    dice::Dice,
    runs::{self, Run},
    trace,
};
use video_types::{ChunkId, NodeId, api::VideoInfo};

use crate::{
    faults::{self, Crash, Event, Fault},
    gateway::{ADMIN_PORT, HTTP_PORT, PART, Proposals},
    nodes::{Cluster, FIVE, NODES, Node, Running, host},
    repair::{all_homes_have, chunks_of, extra_copies},
    run_log::{RunLog, Sent},
    sweep::HOUR,
};

const VIDEO: &str = "/Talk.mp4";
const PARTS: usize = 3;
/// The last part is short.
const SIZE: usize = PART as usize * PARTS - 300;
const SAFE_COPIES: usize = 2;
const BLOCK: u64 = 512;
const POLL: Duration = Duration::from_millis(20);
pub const FOREVER: Duration = Duration::from_secs(24 * 60 * 60);
/// `video put` gives up after two minutes without progress.
const PATIENCE: Duration = Duration::from_secs(150);
const PUTTERS: u64 = 3;
/// Every node reads all its chunks this often.
const CHECK_PERIOD: Duration = Duration::from_secs(10);

/// A machine that runs `video put` and then plays what it has uploaded.
pub struct Putter {
    pub env: Env,
    pub gateway: NodeId,
}

impl Putter {
    pub async fn put(&self, data: &[u8]) -> VideoInfo {
        self.put_through(&[self.gateway], data).await.unwrap()
    }

    /// If one of these gateways fails, the next one takes over. `None` if the nodes have no room.
    pub async fn put_through(&self, gateways: &[NodeId], data: &[u8]) -> Option<VideoInfo> {
        let file = self.env.disk.open_or_create(Path::new(VIDEO)).unwrap();
        file.set_len(0).unwrap();
        file.write_at(0, data).unwrap();
        let gateways = gateways
            .iter()
            .map(|node| format!("http://{}:{HTTP_PORT}", host(*node)));
        let gateways = gateways.collect::<Vec<_>>().join(",").parse().unwrap();
        let video = video_cli::put(self.env.clone(), gateways, Path::new(VIDEO), |_| {}).await;
        let video = match video {
            Err(PutError::Refused(refusal))
                if refusal.status == StatusCode::INSUFFICIENT_STORAGE =>
            {
                return None;
            }
            video => video.unwrap_or_else(|error| panic!("{error:?}")).video,
        };
        assert_eq!(video.size, data.len() as u64);
        Some(video)
    }

    pub async fn play(&self, video: &VideoInfo) -> Bytes {
        let path = format!("/v1/videos/{}/original", video.id);
        let answer = self.send(Method::GET, &path, Bytes::new()).await;
        assert_eq!(answer.status(), StatusCode::OK);
        answer.into_body().collect().await.unwrap().to_bytes()
    }

    pub async fn send(&self, method: Method, path: &str, body: Bytes) -> Response<Incoming> {
        self.try_send(method, path, body).await.unwrap()
    }

    pub async fn send_to_admin(&self, method: Method, path: &str) -> Response<Incoming> {
        let answer = self.exchange(ADMIN_PORT, request(method, path, Bytes::new()));
        answer.await.unwrap()
    }

    /// `None` if the node does not answer.
    pub async fn try_send(
        &self,
        method: Method,
        path: &str,
        body: Bytes,
    ) -> Option<Response<Incoming>> {
        self.exchange(HTTP_PORT, request(method, path, body)).await
    }

    /// `None` if the node does not answer.
    pub async fn exchange(
        &self,
        port: u16,
        mut request: Request<Full<Bytes>>,
    ) -> Option<Response<Incoming>> {
        let host = host(self.gateway);
        let connected = self.env.network.connect(&host, port).await;
        let stream = TokioIo::new(connected.ok()?);
        let (mut sender, connection) = http1::handshake(stream).await.ok()?;
        tokio::spawn(connection);
        request.headers_mut().insert(HOST, host.parse().unwrap());
        sender.send_request(request).await.ok()
    }
}

pub fn request(method: Method, path: &str, body: Bytes) -> Request<Full<Bytes>> {
    let request = Request::builder().method(method).uri(path);
    request.body(Full::new(body)).unwrap()
}

const MP4: &[u8] = b"\0\0\0\x18ftypisom";

/// A video, as far as a gateway can see. Different for every number, and in every part.
pub fn file(number: u64, size: usize) -> Vec<u8> {
    let start = MP4.iter().copied();
    start
        .chain(other_file(number, size).into_iter().skip(MP4.len()))
        .take(size)
        .collect()
}

/// The same without the start of a video.
pub fn other_file(number: u64, size: usize) -> Vec<u8> {
    let parts = (0..).flat_map(|part: u64| {
        let part = [number.to_le_bytes(), part.to_le_bytes()].concat();
        part.into_iter().cycle().take(PART as usize)
    });
    parts.take(size).collect()
}

/// Waits until all nodes know each other.
pub async fn all_joined(nodes: &[Rc<Node>], env: &Env) {
    for node in nodes {
        let count = async |node: &Running| node.map.current().nodes.len();
        while node.ask(count).await != Some(nodes.len()) {
            env.clock.sleep(POLL).await;
        }
    }
}

/// Cuts the power of all nodes, so that only what is synced is left. `gone` stays away.
fn cut_all_power(cluster: &mut Cluster, sim: &mut Sim<'_>, gone: Option<NodeId>) {
    for node in cluster.nodes.clone() {
        let down = if gone == Some(node.id) {
            FOREVER
        } else {
            Duration::ZERO
        };
        let kind = CrashKind::PowerCut;
        cluster.crash(sim, &node, Crash { kind, down });
    }
    let has_looked = |node: &Rc<Node>| node.gateway.as_ref().unwrap().intact().is_some();
    while !cluster.nodes.iter().all(has_looked) {
        sim.step().unwrap();
    }
}

fn copies(cluster: &Cluster, chunk: ChunkId, lost_disk: Option<NodeId>) -> usize {
    let nodes = cluster.nodes.iter();
    let nodes = nodes.filter(|node| Some(node.id) != lost_disk);
    let intact = nodes.map(|node| node.gateway.as_ref().unwrap().intact().unwrap());
    intact.filter(|intact| intact.contains(&chunk)).count()
}

/// Call this right after the power was cut. `lost_disk` is a node whose copies can be gone or bad.
fn check_proposals(cluster: &Cluster, proposals: &Proposals, lost_disk: Option<NodeId>) {
    let safe = SAFE_COPIES - usize::from(lost_disk.is_some());
    for object in &*proposals.lock().unwrap() {
        for chunk in object.chunks() {
            let copies = copies(cluster, *chunk, lost_disk);
            assert!(
                copies >= safe,
                "a manifest was proposed with {copies} synced copies of {chunk}"
            );
        }
    }
}

struct Upload {
    seed: u64,
    gateway: NodeId,
    /// Dies after this many disk calls, counted from the start of the upload.
    victim: NodeId,
    calls: u64,
    kind: CrashKind,
}

/// Uploads a video while the victim dies, and cuts the power of all nodes at the moment when the
/// manifest is first proposed. Returns whether the victim died before that.
fn upload(upload: &Upload) -> bool {
    let mut builder = video_sim::builder(upload.seed);
    builder.simulation_duration(FOREVER);
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();
    let proposals = Proposals::default();
    let mut cluster = Cluster::start_with_gateways(&mut sim, upload.seed, PART, &proposals);

    let started = Rc::new(Cell::new(false));
    let (starting, nodes) = (Rc::clone(&started), cluster.nodes.clone());
    let putter = Putter {
        env: Env::simulated(!upload.seed, SimDisk::new()),
        gateway: upload.gateway,
    };
    sim.client("cli", async move {
        all_joined(&nodes, &putter.env).await;
        starting.set(true);
        let data = file(1, SIZE);
        let video = putter.put(&data).await;
        assert!(putter.play(&video).await == data);
        Ok(())
    });
    while !started.get() {
        sim.step().unwrap();
        cluster.watch(&mut sim);
    }

    // A gateway has to come back, because the client knows no other.
    let returns = upload.victim == upload.gateway;
    let crash = Crash {
        kind: upload.kind,
        down: if returns { POLL * 10 } else { FOREVER },
    };
    let (node, calls) = (upload.victim, upload.calls);
    let fault = Fault {
        at: sim.elapsed(),
        event: Event::CrashInDiskJob { node, calls, crash },
    };
    cluster.inject(&mut sim, &fault);
    let victim = cluster.node(upload.victim);
    let limit = sim.elapsed() + PATIENCE;
    while proposals.lock().unwrap().is_empty() {
        sim.step().unwrap();
        cluster.watch(&mut sim);
        assert!(sim.elapsed() < limit, "nothing was proposed");
    }
    let died = victim.disk_jobs_cut_short() > 0;
    let gone = (died && !returns).then_some(upload.victim);
    cut_all_power(&mut cluster, &mut sim, gone);
    check_proposals(&cluster, &proposals, None);

    while !sim.step().unwrap() {
        cluster.watch(&mut sim);
        assert!(sim.elapsed() < limit, "the upload did not finish");
    }
    died
}

/// More than a node makes from the start of an upload until its manifest is proposed.
const MOST_CALLS: u64 = 50;

#[test]
fn no_video_is_proposed_before_two_homes_have_synced_its_chunks() {
    let mut uploads = Vec::new();
    for victim in NODES {
        for kind in [CrashKind::Kill, CrashKind::PowerCut] {
            uploads.extend((0..MOST_CALLS).map(|calls| Upload {
                seed: calls,
                gateway: NODES[0],
                victim,
                calls,
                kind,
            }));
        }
    }
    let last_death = AtomicU64::new(0);
    runs::on_every_core(&uploads, |chosen| {
        if upload(chosen) {
            last_death.fetch_max(chosen.calls, Ordering::Relaxed);
        }
    });
    let last_death = last_death.into_inner();
    println!("the latest death came after {last_death} disk calls");
    assert!(last_death < MOST_CALLS - 1, "some moments were not tried");
}

#[test]
fn an_upload_completes_with_any_one_node_down() {
    let mut runs = Vec::new();
    for down in NODES {
        for gateway in NODES.into_iter().filter(|gateway| *gateway != down) {
            for kind in [CrashKind::Kill, CrashKind::PowerCut] {
                runs.push((down, gateway, kind));
            }
        }
    }
    runs::on_every_core(&runs, |&(down, gateway, kind)| {
        let mut builder = video_sim::builder(1);
        let mut sim = builder.simulation_duration(PATIENCE).build();
        let proposals = Proposals::default();
        let mut cluster = Cluster::start_with_gateways(&mut sim, 1, PART, &proposals);
        let (ready, is_down) = (Rc::new(Cell::new(false)), Rc::new(Cell::new(false)));
        let (all_ready, may_start) = (Rc::clone(&ready), Rc::clone(&is_down));
        let (nodes, env) = (cluster.nodes.clone(), Env::simulated(2, SimDisk::new()));
        sim.client("cli", async move {
            all_joined(&nodes, &env).await;
            all_ready.set(true);
            while !may_start.get() {
                env.clock.sleep(POLL).await;
            }
            let putter = Putter { env, gateway };
            let data = file(1, SIZE);
            let video = putter.put(&data).await;
            assert!(putter.play(&video).await == data);
            Ok(())
        });
        while !sim.step().unwrap() {
            cluster.watch(&mut sim);
            if ready.get() && !is_down.get() {
                let node = cluster.node(down);
                let crash = Crash {
                    kind,
                    down: FOREVER,
                };
                cluster.crash(&mut sim, &node, crash);
                is_down.set(true);
            }
        }
    });
}

/// The copies that nodes have moved in a run.
#[derive(Debug, Clone, Copy)]
struct Moved {
    /// To `bad/`.
    damaged: usize,
    /// To new homes, after the faults.
    extra: usize,
}

fn draw_for_three(seed: u64) -> Vec<Fault> {
    faults::with_log(seed, faults::draw_with_damage(seed))
}

fn draw_for_five(seed: u64) -> Vec<Fault> {
    faults::with_log(seed, faults::draw_for_five_with_damage(seed))
}

/// Several clients upload one video after another until the faults end. The cluster has three or
/// five nodes, and all of them are gateways. Also returns what the leaders published.
fn run(run: &Run<Fault>, gateways: &'static [NodeId]) -> (Moved, Sent) {
    let mut builder = video_sim::builder(run.seed);
    builder.simulation_duration(FOREVER);
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();
    let proposals = Proposals::default();
    let clients: Vec<_> = (1..=PUTTERS)
        .map(|number| format!("cli-{number}"))
        .collect();
    let mut cluster = if gateways.len() == NODES.len() {
        Cluster::start_with_gateways(&mut sim, run.seed, PART, &proposals)
    } else {
        let silence = crate::short_silence();
        Cluster::start_five_with_gateways(&mut sim, run.seed, PART, &proposals, silence)
    };
    cluster.check_disks_within(CHECK_PERIOD);
    let log = RunLog::of_run(run);
    if let Some(log) = &log {
        cluster.let_leaders_publish(log);
    }

    let end = run.faults.iter().map(Fault::end).max().unwrap_or_default();
    let uploaded = Rc::new(RefCell::new(Vec::<(VideoInfo, BTreeSet<ChunkId>)>::new()));
    let (finished, checked) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(false)));
    for (number, client) in (1..).zip(clients) {
        let dice = Dice::new(!run.seed.rotate_left(8) ^ number);
        let mut putter = Putter {
            // With the seed of a node, both would draw the same request IDs.
            env: Env::simulated(!run.seed.rotate_left(16) ^ (number + 10), SimDisk::new()),
            gateway: NODES[0],
        };
        let (uploaded, finished) = (Rc::clone(&uploaded), Rc::clone(&finished));
        let checked = Rc::clone(&checked);
        sim.client(client, async move {
            let mut videos = Vec::new();
            for round in 0.. {
                if turmoil::sim_elapsed().unwrap() >= end {
                    break;
                }
                putter.gateway = *dice.pick(gateways);
                let size = dice.number(1..u64::from(PART) * 6);
                let data = file(number << 32 | round, size as usize);
                let video = putter.put(&data).await;
                let chunks = chunks_of(&data).collect();
                uploaded.borrow_mut().push((video.clone(), chunks));
                videos.push((video, data));
                putter.env.clock.sleep(dice.millis(0..500)).await;
            }
            finished.set(finished.get() + 1);
            while !checked.get() {
                putter.env.clock.sleep(POLL).await;
            }
            for (video, data) in videos {
                putter.gateway = *dice.pick(gateways);
                assert!(putter.play(&video).await == data, "{video:?}");
            }
            Ok(())
        });
    }

    let mut faults = run.faults.iter().peekable();
    let mut ended = false;
    while finished.get() < PUTTERS {
        sim.step().unwrap();
        cluster.watch(&mut sim);
        while let Some(fault) = faults.next_if(|fault| fault.at <= sim.elapsed()) {
            cluster.inject(&mut sim, fault);
        }
        if !ended && sim.elapsed() >= end {
            ended = true;
            cluster.end_faults();
        }
        assert!(sim.elapsed() < end + PATIENCE, "the uploads do not finish");
    }
    cut_all_power(&mut cluster, &mut sim, None);
    let lost_disk = faults::with_a_bad_disk(&run.faults);
    check_proposals(&cluster, &proposals, lost_disk);

    let settled = Rc::new(Cell::new(None));
    let (nodes, all_settled) = (cluster.nodes.clone(), Rc::clone(&settled));
    let env = Env::simulated(run.seed, SimDisk::new());
    sim.client("observer", async move {
        let state = crate::clients::Clients::new(nodes.clone()).settle().await;
        for (video, _) in &*uploaded.borrow() {
            assert!(state.video(video.id).is_some(), "{video:?} is gone");
        }
        let videos = uploaded.borrow().clone();
        let chunks = videos.into_iter().flat_map(|(_, chunks)| chunks).collect();
        while !all_homes_have(&nodes, state.cluster_map(), &chunks).await {
            env.clock.sleep(POLL).await;
        }
        let extra = extra_copies(&nodes, state.cluster_map(), &chunks).await;
        for node in &nodes {
            node.pass_time(HOUR * 24);
        }
        while extra_copies(&nodes, state.cluster_map(), &chunks).await > 0 {
            env.clock.sleep(POLL).await;
        }
        assert!(all_homes_have(&nodes, state.cluster_map(), &chunks).await);
        let mut damaged = 0;
        for node in &nodes {
            damaged += node.moved_files().await.unwrap();
        }
        all_settled.set(Some(Moved { damaged, extra }));
        Ok(())
    });
    while settled.get().is_none() {
        sim.step().unwrap();
        cluster.watch(&mut sim);
        assert!(
            sim.elapsed() < end + PATIENCE * 2,
            "the nodes do not agree again, or some chunks do not have three good copies"
        );
    }
    checked.set(true);
    while !sim.step().unwrap() {
        cluster.watch(&mut sim);
    }
    let published = log.map(|log| log.changes()).unwrap_or_default();
    (settled.get().unwrap(), published)
}

fn run_all(suite: &str, draw: fn(u64) -> Vec<Fault>, gateways: &'static [NodeId]) {
    let [damaged, extra] = [(); 2].map(|()| AtomicUsize::new(0));
    let all = Mutex::new(Sent::default());
    let runs = runs::check(suite, 0..30, draw, |drawn| {
        let (moved, published) = run(drawn, gateways);
        let mut all = all.lock().unwrap();
        *all = *all + published;
        damaged.fetch_add(moved.damaged, Ordering::Relaxed);
        extra.fetch_add(moved.extra, Ordering::Relaxed);
    });
    let (damaged, extra) = (damaged.into_inner(), extra.into_inner());
    println!("{runs} runs replaced {damaged} damaged copies and moved {extra} after the faults");
    assert!(runs < 30 || damaged > runs / 2, "{damaged}");
    // Three nodes are the homes of every chunk.
    assert!(runs < 30 || extra > runs || gateways.len() == 3, "{extra}");
    let published = all.into_inner().unwrap();
    println!("the leaders published {published:?}");
    assert!(
        runs < 30 || published.are_all_above(runs as u32 / 4),
        "{published:?}"
    );
}

#[test]
fn uploads_survive_when_nodes_fail_at_random_moments() {
    run_all("uploads", draw_for_three, &NODES);
}

/// Two of them keep no metadata, and any of them can be marked Down during an upload.
#[test]
fn uploads_survive_when_five_nodes_fail_at_random_moments() {
    run_all("uploads_to_five", draw_for_five, &FIVE);
}

#[test]
fn a_seed_always_gives_the_same_uploads() {
    crate::check_replays(0..5, draw_for_three, |drawn| {
        trace::of(|| run(drawn, &NODES))
    });
    crate::check_replays(0..3, draw_for_five, |drawn| trace::of(|| run(drawn, &FIVE)));
}
