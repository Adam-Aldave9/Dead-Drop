//! `video put` uploads one video after another and viewers play them, while one node at a time is
//! gone.

use std::{
    cell::{Cell, RefCell},
    future::pending,
    path::Path,
    rc::Rc,
    sync::Mutex,
    time::Duration,
};

use http_body_util::BodyExt;
use hyper::{Method, StatusCode, body::Incoming, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use video_env::{
    Env,
    sim::{Fault, SimDisk},
};
use video_sim::{
    CrashKind,
    dice::Dice,
    millis,
    runs::{self, Run},
};
use video_types::api::VideoInfo;

use crate::{
    LARGE_PART, LONGEST_DELAY, Machine, NO_LIMIT, NODES, PORT, builder,
    client::{Client, original, request, with},
    config, crash, create_data_dir, file,
    put::{Cli, VIDEO},
};

const VIEWERS: [&str; 2] = ["viewer-1", "viewer-2"];
/// Every machine that talks to the nodes.
const CLIENTS: [&str; 4] = ["cli", "operator", VIEWERS[0], VIEWERS[1]];
const MOST_PARTS: u64 = 30;
/// How many messages wait for a reader, so that a slow viewer holds up its node. All clients may
/// connect at once and need one each: four times `video put`, the viewers and the operator.
const SMALL_BUFFERS: usize = 8;
/// How long a player takes for one part, which makes 16 Mbit/s.
const PART_TIME: Duration = Duration::from_millis(50);
/// A viewer gives up a connection after this long without data, as the web page's proxy does.
const LONGEST_SILENCE: Duration = Duration::from_secs(3);
/// The outline's player buffer. A video that gets no data for longer than this stops.
const PLAYER_BUFFER: Duration = Duration::from_secs(12);
/// A node lives this long if its crash waits for a disk call or an upload that never comes.
const LONGEST_LIFE: Duration = Duration::from_secs(5);
/// How long a node may refuse a video because it has to ask a leader and there is none.
const TIME_TO_ELECT: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(20);

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Moment {
    AtOnce,
    /// In the middle of a disk job, after this many more calls.
    InDiskJob(u64),
    /// As soon as `video put` has saved another video. Its last copies are still being written.
    AfterUpload,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct Loss {
    /// Counts from zero.
    node: usize,
    /// Counted from when all nodes are there.
    #[serde(with = "millis")]
    after: Duration,
    moment: Moment,
    kind: CrashKind,
    /// The node stays away for at least this long, and until every video has been read without it.
    #[serde(with = "millis")]
    down: Duration,
}

/// Each node is lost at least once, so every video has to live on the copies of any two.
fn draw_losses(seed: u64) -> Vec<Loss> {
    let dice = Dice::new(seed);
    let (first, step) = (dice.number(0..3), dice.number(1..3));
    let loss = |number| Loss {
        node: ((first + step * number) % 3) as usize,
        after: dice.millis(0..3_000),
        moment: match dice.number(0..3) {
            0 => Moment::AtOnce,
            1 => Moment::InDiskJob(dice.number(0..60)),
            _ => Moment::AfterUpload,
        },
        kind: *dice.pick(&[CrashKind::Kill, CrashKind::PowerCut]),
        down: dice.millis(0..5_000),
    };
    (0..dice.number(3..6)).map(loss).collect()
}

struct Node {
    number: usize,
    machine: Machine,
    is_down: Cell<bool>,
    deaths: Cell<usize>,
}

impl Node {
    async fn live(&self) -> ! {
        let Machine { env, disk, .. } = &self.machine;
        while self.is_down.get() {
            env.clock.sleep(POLL).await;
        }
        create_data_dir(env);
        let config = config(self.number, NO_LIMIT, LARGE_PART);
        let result = video_node::run(env.clone(), config, pending()).await;
        assert!(disk.fault_reached(), "the node gave up: {result:?}");
        pending().await
    }
}

/// A video that `video put` has reported as saved.
struct Saved {
    info: VideoInfo,
    data: Vec<u8>,
}

/// What the machines of one run know of each other.
#[derive(Default)]
struct Shared {
    saved: RefCell<Vec<Rc<Saved>>>,
    /// The node that has to die now, and how.
    doomed: Cell<Option<Loss>>,
    no_more_losses: Cell<bool>,
    no_more_uploads: Cell<bool>,
    report: RefCell<Report>,
}

#[derive(Debug, Default, PartialEq)]
struct Report {
    events: Vec<String>,
    longest_gap: Duration,
    /// How often a video broke off, so that its viewer moved on to another node.
    cut_videos: usize,
    saved_without_a_node: usize,
}

impl Shared {
    fn note(&self, event: String) {
        let time = turmoil::sim_elapsed().unwrap();
        self.report
            .borrow_mut()
            .events
            .push(format!("{time:?} {event}"));
    }
}

/// Uploads one video after another, each with other bytes.
async fn upload(cli: Cli, dice: Dice, nodes: [Rc<Node>; 3], shared: Rc<Shared>) -> turmoil::Result {
    Client::new().ready().await;
    for number in 0_u8.. {
        let size = dice.number(1..u64::from(LARGE_PART) * MOST_PARTS) as usize;
        let data: Vec<_> = file(size).iter().map(|byte| byte ^ number).collect();
        let source = cli.env.disk.open_or_create(Path::new(VIDEO)).unwrap();
        source.set_len(0).unwrap();
        cli.edit(0, &data);
        let info = cli.put().await.unwrap();
        assert_eq!(info.size, size as u64);
        shared.note(format!("saved {info:?}"));
        let is_one_gone = nodes.iter().any(|node| node.is_down.get());
        shared.report.borrow_mut().saved_without_a_node += usize::from(is_one_gone);
        shared
            .saved
            .borrow_mut()
            .push(Rc::new(Saved { info, data }));
        if shared.no_more_losses.get() {
            break;
        }
        cli.env.clock.sleep(dice.millis(0..3_000)).await;
    }
    shared.no_more_uploads.set(true);
    Ok(())
}

/// Loses one node after another. While one is gone, the other two must have every video.
async fn operate(losses: Vec<Loss>, nodes: [Rc<Node>; 3], shared: Rc<Shared>) -> turmoil::Result {
    let env = Env::simulated(4, SimDisk::new());
    let wait_until = async |is_true: &dyn Fn() -> bool| {
        while !is_true() {
            env.clock.sleep(Duration::from_millis(1)).await;
        }
    };
    wait_until(&|| !shared.saved.borrow().is_empty()).await;
    for loss in losses {
        env.clock.sleep(loss.after).await;
        let (node, host) = (&nodes[loss.node], NODES[loss.node]);
        let (disk, uploads) = (&node.machine.disk, shared.saved.borrow().len());
        if let Moment::InDiskJob(calls) = loss.moment {
            disk.break_after(calls, Fault::Stop);
        }
        let has_come = || match loss.moment {
            Moment::AtOnce => true,
            Moment::InDiskJob(_) => disk.fault_reached(),
            Moment::AfterUpload => shared.saved.borrow().len() > uploads,
        };
        // It dies anyway if its moment does not come.
        let _ = env.timeout(LONGEST_LIFE, wait_until(&has_come)).await;
        shared.doomed.set(Some(loss));
        wait_until(&|| node.is_down.get()).await;
        shared.note(format!("{host} died"));
        let end = env.clock.instant() + loss.down;
        let others = [1, 2].map(|next| NODES[(loss.node + next) % 3]);
        tokio::join!(read_all(others[0], &shared), read_all(others[1], &shared));
        env.clock
            .sleep(end.saturating_duration_since(env.clock.instant()))
            .await;
        node.is_down.set(false);
        while !Client::of(host).can_connect().await {
            env.clock.sleep(POLL).await;
        }
        shared.note(format!("{host} is back"));
    }
    shared.no_more_losses.set(true);
    wait_until(&|| shared.no_more_uploads.get()).await;
    for host in NODES {
        read_all(host, &shared).await;
        let listed = Client::of(host).videos().await;
        assert_eq!(listed.len(), shared.saved.borrow().len());
    }
    Ok(())
}

/// Reads every saved video through one node.
async fn read_all(host: &'static str, shared: &Shared) {
    let client = Client::of(host);
    let saved = shared.saved.borrow().clone();
    for video in saved {
        let limit = client.env.clock.instant() + TIME_TO_ELECT;
        loop {
            let answer = client.get(&original(video.info.id)).await;
            if answer.status == StatusCode::OK {
                assert!(answer.body == video.data, "{:?}", video.info);
                break;
            }
            // A node that is behind has to ask the leader, and there may be none at the moment.
            assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(client.env.clock.instant() < limit, "{:?}", video.info);
            client.env.clock.sleep(POLL).await;
        }
    }
}

/// Plays random videos at video speed, like a browser: if one breaks off, it asks another node
/// for the rest.
struct Viewer {
    env: Env,
    dice: Dice,
    nodes: [Rc<Node>; 3],
    /// The one that it uses.
    node: Cell<usize>,
    shared: Rc<Shared>,
}

impl Viewer {
    async fn watch_all(self) -> turmoil::Result {
        while !self.shared.no_more_uploads.get() {
            let video = {
                let saved = self.shared.saved.borrow();
                (!saved.is_empty()).then(|| Rc::clone(self.dice.pick(&saved)))
            };
            match video {
                Some(video) => self.watch(&video).await,
                None => self.env.clock.sleep(POLL).await,
            }
        }
        Ok(())
    }

    async fn watch(&self, video: &Saved) {
        self.node.set(self.dice.number(0..3) as usize);
        let (mut received, mut waiting_since) = (0, self.env.clock.instant());
        while received < video.data.len() {
            let node = &self.nodes[self.node.get()];
            let deaths = node.deaths.get();
            let mut body = self.ask(&video.info, received).await;
            while let Some(answer) = &mut body
                && received < video.data.len()
            {
                let next = self.env.timeout(LONGEST_SILENCE, answer.frame()).await;
                let Ok(Some(Ok(frame))) = next else {
                    let host = NODES[node.number];
                    assert!(node.deaths.get() > deaths, "{host} stopped a video");
                    self.shared.report.borrow_mut().cut_videos += 1;
                    let how = if next.is_err() {
                        "fell silent"
                    } else {
                        "cut the connection"
                    };
                    self.shared.note(format!("{host} {how} at byte {received}"));
                    break;
                };
                let data = frame.into_data().unwrap();
                assert!(video.data[received..].starts_with(&data));
                received += data.len();
                self.note_gap(waiting_since);
                let parts = data.len() as f64 / f64::from(LARGE_PART);
                self.env.clock.sleep(PART_TIME.mul_f64(parts)).await;
                waiting_since = self.env.clock.instant();
            }
            if received < video.data.len() {
                self.node.set((self.node.get() + 1) % 3);
                self.env.clock.sleep(POLL).await;
            }
        }
    }

    fn note_gap(&self, since: tokio::time::Instant) {
        let gap = self.env.clock.instant() - since;
        let mut report = self.shared.report.borrow_mut();
        report.longest_gap = report.longest_gap.max(gap);
    }

    async fn ask(&self, video: &VideoInfo, from: usize) -> Option<Incoming> {
        let connecting = self.env.network.connect(NODES[self.node.get()], PORT);
        let connected = self.env.timeout(LONGEST_SILENCE, connecting).await;
        let stream = TokioIo::new(connected.ok()?.ok()?);
        let (mut sender, connection) = http1::handshake(stream).await.ok()?;
        tokio::spawn(connection);
        let asking = with(
            request(Method::GET, &original(video.id), ""),
            "range",
            &format!("bytes={from}-"),
        );
        let answering = sender.send_request(asking);
        let answer = self.env.timeout(LONGEST_SILENCE, answering).await;
        let answer = answer.ok()?.ok()?;
        match answer.status() {
            StatusCode::PARTIAL_CONTENT => Some(answer.into_body()),
            StatusCode::SERVICE_UNAVAILABLE => None,
            status => panic!("{status} for {video:?}"),
        }
    }
}

fn run(run: &Run<Loss>) -> Report {
    let seed = run.seed;
    let mut sim = builder(seed).tcp_capacity(SMALL_BUFFERS).build();
    let shared = Rc::<Shared>::default();
    let nodes = [0, 1, 2].map(|number| {
        let node = Rc::new(Node {
            number,
            machine: Machine::new(seed.rotate_left(32) ^ (number as u64 + 1)),
            is_down: Cell::default(),
            deaths: Cell::default(),
        });
        let living = Rc::clone(&node);
        sim.host(NODES[number], move || {
            let node = Rc::clone(&living);
            async move { node.live().await }
        });
        node
    });

    let cli = Cli::seeded(!seed, &NODES);
    let uploading = upload(cli, Dice::new(!seed), nodes.clone(), Rc::clone(&shared));
    let operating = operate(run.faults.clone(), nodes.clone(), Rc::clone(&shared));
    sim.client("cli", uploading);
    sim.client("operator", operating);
    for (number, name) in (1..).zip(VIEWERS) {
        let seed = !seed.rotate_left(8) ^ number;
        let viewer = Viewer {
            env: Env::simulated(seed, SimDisk::new()),
            dice: Dice::new(seed),
            nodes: nodes.clone(),
            node: Cell::default(),
            shared: Rc::clone(&shared),
        };
        sim.client(name, viewer.watch_all());
    }

    while !sim.step().unwrap() {
        if let Some(loss) = shared.doomed.take() {
            let node = &nodes[loss.node];
            node.is_down.set(true);
            node.deaths.set(node.deaths.get() + 1);
            let (host, disk) = (NODES[loss.node], &node.machine.disk);
            crash(&mut sim, host, disk, loss.kind, &CLIENTS, LONGEST_DELAY);
        }
    }
    shared.report.take()
}

#[test]
fn no_video_stops_or_gets_lost_when_one_node_after_another_dies() {
    let reports = Mutex::new(Vec::new());
    let runs = runs::check("losses", 0..30, draw_losses, |drawn| {
        let report = run(drawn);
        let gap = report.longest_gap;
        assert!(gap < PLAYER_BUFFER, "a video got no data for {gap:?}");
        reports.lock().unwrap().push(report);
    });
    let reports = reports.into_inner().unwrap();
    let longest = reports.iter().map(|report| report.longest_gap).max();
    let cut: usize = reports.iter().map(|report| report.cut_videos).sum();
    let saved = reports.iter().map(|report| report.saved_without_a_node);
    let saved: usize = saved.sum();
    println!(
        "{runs} runs: {cut} videos broke off, {saved} were saved while a node was gone, and \
         the longest gap was {:?}",
        longest.unwrap()
    );
    assert!(runs < 30 || cut.min(saved) > runs / 2, "{cut} {saved}");
}

#[test]
fn a_seed_always_gives_the_same_losses() {
    runs::on_every_core(&[0, 1, 2, 3, 4], |&seed| {
        let faults = draw_losses(seed);
        let drawn = Run { seed, faults };
        assert_eq!(run(&drawn), run(&drawn), "seed {seed}");
    });
}
