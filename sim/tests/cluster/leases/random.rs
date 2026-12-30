//! Clients upload the same few files, watch them and delete them again, while nodes and workers fail
//! at random moments and hours go by.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    iter,
    ops::Add,
    panic::{self, AssertUnwindSafe},
    rc::Rc,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use http_body_util::BodyExt;
use hyper::{Method, StatusCode, body::Bytes};
use serde::{Deserialize, Serialize};
use video_env::{Env, sim::SimDisk};
use video_meta::{JobState, QueuedJob, State};
use video_sim::{
    CrashKind,
    dice::Dice,
    millis,
    runs::{self, Run},
    trace,
};
use video_storage::{Deletion, Mistake};
use video_types::{
    Change, ChunkId, FileKind, NodeId, Object, ObjectId, Planned, Progress, Quality, RequestId,
    ToolVersion, VideoId,
    api::{VideoDetails, VideoInfo},
};

use super::{
    analytics::{self, Analytics, Death, Told, Turned},
    audience::{self, Audience},
    fake_tools::{Expected, Fate, Fates, Made, bytes_at, chunks_made_from, is_made_from, older},
    heat::{self, Answers, Decided, Decider, Decision},
    ledger::Counts,
    workers::{Number, Tools, Trouble, Workers},
};
use crate::{
    clients::Clients,
    faults::{self, Crash, Event, Fault, LAST},
    gateway::{HTTP_PORT, PART},
    nodes::{Cluster, FIVE, NODES, Node, Running, SIX, Sweeping, host},
    repair::{SOON, chunks_of},
    run_log::{RunLog, Sent},
    sweep::{
        Extra, HOUR,
        random::{
            BLOCK, CLIENTS, Client, NO_VIDEO, PATIENCE, Planted, Uploaded, check_the_end, data_of,
        },
    },
    uploads::{FOREVER, Putter},
};

pub const MAIN_TEST: &str = "leases::random::every_video_is_made_whoever_fails";

/// Few, so that the same one often comes back after its video was deleted. One is no video.
const FILES: u64 = 6;
/// Fewer, because each tool makes chunks of its own from them.
const FILES_WITH_UPDATES: u64 = NO_VIDEO + 1;
const WORKERS: Number = 3;
/// Short enough for a worker to be away for longer.
pub const LEASE_OVER: Duration = Duration::from_secs(6);
/// Longer than any job waits after a failure.
const LONGEST_WAIT: Duration = Duration::from_mins(5);
/// How long the jobs that are left may take once nothing fails any more.
const TIME_FOR_JOBS: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum Happening {
    Worker {
        #[serde(with = "millis")]
        at: Duration,
        worker: Number,
        trouble: Trouble,
    },
    /// It starts again after this long, and is then built for the newest tools.
    Update {
        #[serde(with = "millis")]
        at: Duration,
        update: Updated,
        #[serde(with = "millis")]
        down: Duration,
    },
    /// It hits the next worker that makes the last part of a size.
    LastPart {
        #[serde(with = "millis")]
        at: Duration,
        last_part: Trouble,
    },
    Heat(Decision),
    Audience(Audience),
    Analytics(Death),
    Node(Fault),
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Updated {
    Node(NodeId),
    Worker(Number),
}

impl Happening {
    fn at(&self) -> Duration {
        match self {
            Self::Worker { at, .. } | Self::Update { at, .. } | Self::LastPart { at, .. } => *at,
            Self::Heat(decision) => decision.at,
            Self::Audience(audience) => audience.at,
            Self::Analytics(death) => death.at,
            Self::Node(fault) => fault.at,
        }
    }

    fn end(&self) -> Duration {
        match self {
            Self::Worker { at, trouble, .. } => *at + trouble.lasts(),
            Self::Update { at, down, .. } => *at + *down,
            Self::LastPart { at, last_part } => *at + last_part.lasts(),
            Self::Heat(decision) => decision.at,
            Self::Audience(audience) => audience.at,
            Self::Analytics(death) => death.at + death.analytics.down,
            Self::Node(fault) => fault.end(),
        }
    }
}

/// In half of the runs, an audience watches the videos while the gateways have an event log. In half
/// of these, an analytics node decides which videos are hot, and in the others somebody else does.
fn draw(seed: u64) -> Vec<Happening> {
    let Some(log) = faults::draw_log(seed) else {
        return draw_failures(seed);
    };
    // The kind of log depends on the seed within its eight, so each half has every kind.
    if (seed / 8).is_multiple_of(2) {
        let mut all = draw_with_decisions(seed);
        all.extend(draw_audience(seed, log));
        all.sort_by_key(Happening::at);
        return all;
    }
    let mut all = draw_without_decisions(seed);
    all.extend(draw_audience(seed, analytics::prolong(log)));
    let audiences = analytics::draw_audiences(seed);
    all.extend(audiences.into_iter().map(Happening::Audience));
    let (crashes, deaths) = analytics::draw(seed);
    all.extend(crashes.into_iter().map(Happening::Node));
    all.extend(deaths.into_iter().map(Happening::Analytics));
    all.sort_by_key(Happening::at);
    all
}

/// The log only does what is in `log`. If that is empty, there is none.
fn draw_with_audience(seed: u64, log: Vec<Fault>) -> Vec<Happening> {
    let mut all = draw_failures(seed);
    all.extend(draw_audience(seed, log));
    all.sort_by_key(Happening::at);
    all
}

fn draw_audience(seed: u64, log: Vec<Fault>) -> impl Iterator<Item = Happening> {
    let audience = Happening::Audience(audience::draw(seed));
    iter::once(audience).chain(log.into_iter().map(Happening::Node))
}

/// What can happen to five nodes, and to the workers on top of it. In half of the runs hours go by,
/// which ends every lease, and half of them begin with older tools and update everything one by one.
/// In half of them, somebody also decides which videos are hot.
fn draw_failures(seed: u64) -> Vec<Happening> {
    if heat::is_drawn(seed) {
        draw_with_decisions(seed)
    } else {
        draw_without_decisions(seed)
    }
}

fn draw_with_decisions(seed: u64) -> Vec<Happening> {
    let mut all = draw_troubles(seed);
    let (faults, decisions) = heat::draw(seed);
    all.extend(faults.into_iter().map(Happening::Node));
    all.extend(decisions.into_iter().map(Happening::Heat));
    all.sort_by_key(Happening::at);
    all
}

fn draw_without_decisions(seed: u64) -> Vec<Happening> {
    let mut all = draw_troubles(seed);
    all.extend(draw_quiet_end(seed));
    all.sort_by_key(Happening::at);
    all
}

fn draw_troubles(seed: u64) -> Vec<Happening> {
    let dice = Dice::new(seed.rotate_left(12));
    let mut faults = if dice.percent(66) {
        faults::draw_for_five_with_lost_disks(seed)
    } else {
        faults::draw_for_five(seed)
    };
    if dice.percent(50) {
        let mut at = dice.millis(3_000..12_000);
        while at < LAST {
            let event = Event::PassTime(faults::draw_hours(&dice));
            faults.push(Fault { at, event });
            at += dice.millis(3_000..12_000);
        }
    }
    let mut all: Vec<_> = faults.into_iter().map(Happening::Node).collect();
    let mut at = dice.millis(1_000..4_000);
    while at < LAST {
        all.push(Happening::Worker {
            at,
            worker: dice.number(0..WORKERS as u64) as Number,
            trouble: draw_trouble(&dice),
        });
        at += dice.millis(200..5_000);
    }
    all.extend(draw_last_parts(seed));
    let dice = Dice::new(seed.rotate_left(28));
    if dice.percent(50) {
        // Often one node still has the older tools while the others renew jobs.
        let last = dice.percent(50).then(|| Updated::Node(*dice.pick(&NODES)));
        let nodes = NODES.into_iter().map(Updated::Node);
        let updates = nodes.chain((0..WORKERS).map(Updated::Worker));
        all.extend(updates.map(|update| {
            let at = match last {
                Some(last) if last == update => 10_000..20_000,
                Some(_) => 1_000..4_000,
                None => 1_000..20_000,
            };
            Happening::Update {
                at: dice.millis(at),
                update,
                down: dice.millis(0..2_000),
            }
        }));
    }
    all
}

/// A leader gives a job to a second worker only if no other job waits and if the first one takes twice
/// as long as for another part of the same size.
fn draw_last_parts(seed: u64) -> Vec<Happening> {
    let dice = Dice::new(seed.rotate_left(4));
    let troubles = [
        Trouble::Freeze(dice.millis(3_000..10_000)),
        Trouble::Freeze(dice.millis(3_000..10_000)),
        Trouble::Stop(dice.millis(0..4_000)),
    ];
    let parts = troubles.map(|last_part| Happening::LastPart {
        at: dice.millis(3_000..16_000),
        last_part,
    });
    parts.into()
}

/// Only after some undisturbed time does a leader give up a silent worker, or renew the jobs of an
/// older version. So some workers fall silent once all other faults are over, and a node dies at
/// about the moment at which the leader acts.
fn draw_quiet_end(seed: u64) -> Vec<Happening> {
    let dice = Dice::new(seed.rotate_left(44));
    let silent = (0..WORKERS).filter(|_| dice.percent(60)).map(|worker| {
        let lasts = dice.millis(7_000..12_000);
        Happening::Worker {
            at: LAST + dice.millis(0..1_500),
            worker,
            trouble: *dice.pick(&[Trouble::Freeze(lasts), Trouble::CutOff(lasts)]),
        }
    });
    let mut all: Vec<_> = silent.collect();
    let crash = Crash {
        kind: *dice.pick(&[CrashKind::Kill, CrashKind::PowerCut]),
        down: dice.millis(0..2_000),
    };
    all.push(Happening::Node(Fault {
        at: LAST + dice.millis(7_000..10_000),
        event: Event::Crash {
            node: *dice.pick(&NODES),
            crash,
        },
    }));
    all
}

fn draw_trouble(dice: &Dice) -> Trouble {
    // Both sides of the limit after which a lease is over.
    let lasts = dice.millis(100..12_000);
    match dice.number(0..100) {
        0..30 => Trouble::Kill(dice.millis(0..4_000)),
        30..48 => Trouble::Stop(dice.millis(0..4_000)),
        48..65 => Trouble::Freeze(lasts),
        65..80 => Trouble::CutOff(lasts),
        _ => Trouble::HideFromLeader(lasts),
    }
}

/// As a gateway names it.
pub fn object_of(data: &[u8]) -> Object {
    Object::new(data.len() as u64, PART, chunks_of(data).collect()).unwrap()
}

/// Of these files and of everything that these tools can make of the videos among them.
pub fn all_chunks(
    files: impl IntoIterator<Item = Vec<u8>>,
    tools: &[ToolVersion],
) -> BTreeSet<ChunkId> {
    let chunks = files.into_iter().flat_map(|data| {
        let object = object_of(&data);
        let is_video = FileKind::recognize(&data, "").is_video();
        let made = is_video.then(|| chunks_made_from(object.id(), tools));
        made.into_iter().flatten().chain(object.chunks().to_vec())
    });
    chunks.collect()
}

struct Viewer {
    client: Client,
    watched: Rc<Cell<u32>>,
}

impl Viewer {
    async fn work(&mut self, until: Duration) {
        while turmoil::sim_elapsed().unwrap() < until {
            match self.client.dice.number(0..100) {
                0..45 => {
                    let mut gateways = FIVE;
                    let first = self.client.dice.number(0..FIVE.len() as u64);
                    gateways.rotate_left(first as usize);
                    self.client.upload(&gateways).await;
                }
                45..70 => self.client.delete().await,
                _ => self.watch_any().await,
            }
            let pause = self.client.dice.millis(0..1_000);
            self.client.putter.env.clock.sleep(pause).await;
        }
    }

    /// Any node may fail to answer, but none may send anything else than what was made.
    async fn watch_any(&mut self) {
        let count = self.client.uploaded.borrow().len() as u64;
        if count == 0 {
            return;
        }
        let chosen = self.client.dice.number(0..count) as usize;
        let (video, file) = self.client.uploaded.borrow()[chosen].clone();
        self.client.putter.gateway = *self.client.dice.pick(&FIVE);
        let (putter, dice) = (&self.client.putter, &self.client.dice);
        let watching = async {
            let details = details(putter, video.id).await?;
            let version = details.processing?.newest_version?;
            let qualities: Vec<_> = version.qualities.into_iter().collect();
            let original = object_of(&data_of(file)).id();
            watch(&putter.env, video.id, original, *dice.pick(&qualities)).await
        };
        if let Ok(Some(())) = putter.env.timeout(SOON * 3, watching).await {
            self.watched.set(self.watched.get() + 1);
        }
    }
}

/// `None` if the node does not answer.
async fn details(putter: &Putter, id: VideoId) -> Option<VideoDetails> {
    let path = format!("/v1/videos/{id}");
    let answer = putter.try_send(Method::GET, &path, Bytes::new()).await?;
    if answer.status() != StatusCode::OK {
        return None;
    }
    let body = answer.into_body().collect().await.ok()?;
    Some(serde_json::from_slice(&body.to_bytes()).unwrap())
}

/// Returns `None` if the nodes cannot show all of it.
pub async fn watch(env: &Env, video: VideoId, original: ObjectId, quality: Quality) -> Option<()> {
    let gateways = FIVE.map(|node| format!("http://{}:{HTTP_PORT}", host(node)));
    let gateways = gateways.join(",").parse().unwrap();
    let wrong = Mutex::new(Vec::new());
    let received = |path: &str, data: &Bytes| {
        if !bytes_at(original, path).contains(data) {
            let mut wrong = wrong.lock().unwrap_or_else(PoisonError::into_inner);
            wrong.push(path.to_owned());
        }
    };
    let watched = video_cli::watch(env.clone(), gateways, video, Some(quality), received).await;
    let wrong = wrong.into_inner().unwrap();
    assert!(wrong.is_empty(), "these have other bytes: {wrong:?}");
    watched.ok().map(drop)
}

/// How often each thing happened between the faults.
#[derive(Debug, Clone, Copy, Default)]
struct Report {
    jobs: Counts,
    watched: u32,
    answers: Answers,
    extra: Extra,
    sent: Sent,
    turned: Turned,
    /// Of those, the ones in runs whose log stopped for good.
    hot_without_log: u32,
}

impl Add for Report {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            jobs: self.jobs + other.jobs,
            watched: self.watched + other.watched,
            answers: self.answers + other.answers,
            extra: self.extra + other.extra,
            sent: self.sent + other.sent,
            turned: self.turned + other.turned,
            hot_without_log: self.hot_without_log + other.hot_without_log,
        }
    }
}

fn run(run: &Run<Happening>, planted: Planted) -> Report {
    let mut builder = video_sim::builder(run.seed);
    builder.simulation_duration(FOREVER);
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();
    let dice = Dice::new(!run.seed.rotate_left(40));
    let sweeping = Sweeping {
        deletion: Deletion::Delete,
        mistake: planted.in_sweep,
        mistake_with_list: planted.in_list,
        longest_wait: Duration::from_millis(*dice.pick(&[0, 4, 40])),
        ..Sweeping::default()
    };
    let is_update = |happening: &Happening| matches!(happening, Happening::Update { .. });
    let is_updated = run.faults.iter().any(is_update);
    let (files, tools) = if is_updated {
        (FILES_WITH_UPDATES, vec![older(), ToolVersion::current()])
    } else {
        (FILES, vec![ToolVersion::current()])
    };
    let all = all_chunks((0..files).map(data_of), &tools);
    let silence = crate::short_silence().with_leases_over_after(LEASE_OVER);
    let decisions = run.faults.iter().filter_map(|happening| match happening {
        Happening::Heat(decision) => Some(decision.clone()),
        Happening::Worker { .. }
        | Happening::Update { .. }
        | Happening::LastPart { .. }
        | Happening::Audience(_)
        | Happening::Analytics(_)
        | Happening::Node(_) => None,
    });
    let decisions: Vec<_> = decisions.collect();
    let mut cluster = if decisions.is_empty() {
        Cluster::start_sweeping(&mut sim, run.seed, FIVE, silence, sweeping, all.clone())
    } else {
        Cluster::start_sweeping(&mut sim, run.seed, SIX, silence, sweeping, all.clone())
    };
    let fates = Fates::Drawn {
        seed: run.seed.rotate_left(20),
    };
    let tools = Tools {
        fates,
        fastest: 10,
        slowest: *dice.pick(&[200, 1_000, 3_000]),
        failures: *dice.pick(&[0, 10, 30]),
    };
    cluster.workers = Some(Workers::start(&mut sim, run.seed, WORKERS, tools));
    if is_updated {
        for node in &cluster.nodes {
            node.tool.replace(older());
        }
        for worker in &cluster.workers.as_ref().unwrap().hosts {
            worker.tool.replace(older());
        }
    }
    let is_about_the_log = |happening: &Happening| match happening {
        Happening::Node(fault) => fault.event.is_about_the_log(),
        Happening::Worker { .. }
        | Happening::Update { .. }
        | Happening::LastPart { .. }
        | Happening::Heat(_)
        | Happening::Audience(_)
        | Happening::Analytics(_) => false,
    };
    let has_log = run.faults.iter().any(is_about_the_log);
    let log = has_log.then(|| Arc::new(RunLog::new(run.seed)));
    if let Some(log) = &log {
        cluster.use_log(log);
    }
    let is_death = |happening: &Happening| matches!(happening, Happening::Analytics(_));
    let has_analytics = run.faults.iter().any(is_death);
    if has_analytics && let Some(log) = &log {
        cluster.let_leaders_publish(log);
        cluster.analytics = Some(Analytics::start(&mut sim, run.seed, log));
    }
    for gateway in cluster
        .nodes
        .iter()
        .filter_map(|node| node.gateway.as_ref())
    {
        gateway.mistake.set(planted.in_gateway);
        gateway.has_analytics.set(has_analytics);
    }
    let (fewest, extra) = {
        let copies = cluster.copies.as_ref().unwrap();
        (copies.fewest(), copies.extra())
    };

    let loses_a_disk = run.faults.iter().any(|happening| match happening {
        Happening::Node(fault) => matches!(fault.event, Event::ChangeDisk { .. }),
        Happening::Worker { .. }
        | Happening::Update { .. }
        | Happening::LastPart { .. }
        | Happening::Heat(_)
        | Happening::Audience(_)
        | Happening::Analytics(_) => false,
    });
    let safe = if loses_a_disk { 1 } else { 2 };
    let end = run.faults.iter().map(Happening::end).max();
    let end = end.unwrap_or_default();
    let clients_leave = if has_analytics {
        analytics::CLIENTS_LEAVE
    } else {
        end
    };
    let (uploaded, finished) = (Uploaded::default(), Rc::new(Cell::new(0)));
    let watched = Rc::new(Cell::new(0));
    for number in 1..=CLIENTS {
        let mut viewer = Viewer {
            client: Client {
                dice: Dice::new(!run.seed.rotate_left(8) ^ number),
                putter: Putter {
                    env: Env::simulated(!run.seed.rotate_left(16) ^ (number + 10), SimDisk::new()),
                    gateway: FIVE[0],
                },
                nodes: cluster.nodes.clone(),
                files,
                uploaded: Rc::clone(&uploaded),
            },
            watched: Rc::clone(&watched),
        };
        let finished = Rc::clone(&finished);
        sim.client(format!("cli-{number}"), async move {
            viewer.work(clients_leave).await;
            finished.set(finished.get() + 1);
            Ok(())
        });
    }
    let answers = Rc::new(Cell::new(Answers::default()));
    let (many, one): (Vec<_>, Vec<_>) = decisions
        .into_iter()
        .partition(|decision| matches!(decision.heat, Decided::Many(_)));
    let deciders = [many, one].into_iter().zip(CLIENTS + 1..);
    let deciders: Vec<_> = deciders.filter(|(all, _)| !all.is_empty()).collect();
    let audiences = run.faults.iter().filter_map(|happening| match happening {
        Happening::Audience(audience) => Some(audience.clone()),
        Happening::Worker { .. }
        | Happening::Update { .. }
        | Happening::LastPart { .. }
        | Happening::Heat(_)
        | Happening::Analytics(_)
        | Happening::Node(_) => None,
    });
    let audiences: Vec<_> = audiences.collect();
    let has_audience = !audiences.is_empty();
    let told = Rc::new(RefCell::new(Told::default()));
    let working = CLIENTS + (deciders.len() + audiences.len()) as u64;
    for (number, audience) in (0..).zip(audiences) {
        let env = Env::simulated(!run.seed.rotate_left(16) ^ (number * 20), SimDisk::new());
        let dice = Dice::new(!run.seed.rotate_left(8) ^ (number * 20));
        let (nodes, finished) = (cluster.nodes.clone(), Rc::clone(&finished));
        let told = Rc::clone(&told);
        sim.client(format!("audience-{number}"), async move {
            audience::work(env, dice, audience, nodes, told, end).await;
            finished.set(finished.get() + 1);
            Ok(())
        });
    }
    for (decisions, number) in deciders {
        let client = Client {
            dice: Dice::new(!run.seed.rotate_left(8) ^ number),
            putter: Putter {
                env: Env::simulated(!run.seed.rotate_left(16) ^ (number + 10), SimDisk::new()),
                gateway: FIVE[0],
            },
            nodes: cluster.nodes.clone(),
            files,
            uploaded: Uploaded::default(),
        };
        let mut decider = Decider::new(client, Rc::clone(&answers));
        let finished = Rc::clone(&finished);
        sim.client(format!("decider-{number}"), async move {
            decider.work(decisions).await;
            finished.set(finished.get() + 1);
            Ok(())
        });
    }
    let nodes = cluster.nodes.clone();
    let env = Env::simulated(run.seed, SimDisk::new());
    let log_events = run
        .faults
        .iter()
        .filter(|happening| is_about_the_log(happening));
    let log_always_works = log_events.eq([&Happening::Node(faults::LOG_STARTS)]);
    let stop_deciding = cluster.analytics.as_ref().map(Analytics::stop);
    sim.client("observer", async move {
        while finished.get() < working || turmoil::sim_elapsed().unwrap() < end {
            env.clock.sleep(SOON / 10).await;
        }
        let uploaded = uploaded.take();
        let watchable = check_the_videos(&env, &nodes, fates, &uploaded).await;
        if has_audience {
            audience::check_that_nobody_waits(&env, &watchable, &told).await;
        }
        if let Some(stop_deciding) = stop_deciding {
            analytics::check_the_counts(&env, &nodes, &told.take(), &watchable, log_always_works)
                .await;
            // What is hot must no longer change, also not through a late message.
            stop_deciding.await;
            env.clock.sleep(SOON).await;
        }
        check_the_end(env, nodes, all, uploaded).await;
        Ok(())
    });

    let mut faults = run.faults.iter().peekable();
    let mut report = None;
    let mut for_last_parts = Vec::new();
    while !sim.step().unwrap() {
        cluster.watch(&mut sim);
        while let Some(happening) = faults.next_if(|happening| happening.at() <= sim.elapsed()) {
            match happening {
                Happening::Worker {
                    worker, trouble, ..
                } => {
                    let workers = cluster.workers.as_mut().unwrap();
                    workers.inject(&mut sim, &cluster.nodes, *worker, *trouble);
                }
                Happening::Update { update, down, .. } => match *update {
                    Updated::Node(node) => {
                        cluster.node(node).tool.replace(ToolVersion::current());
                        let crash = Crash {
                            kind: CrashKind::Kill,
                            down: *down,
                        };
                        cluster.crash(&mut sim, &cluster.node(node), crash);
                    }
                    Updated::Worker(number) => {
                        let workers = cluster.workers.as_mut().unwrap();
                        workers.hosts[number].tool.replace(ToolVersion::current());
                        let restart = Trouble::Kill(*down);
                        workers.inject(&mut sim, &cluster.nodes, number, restart);
                    }
                },
                Happening::LastPart { last_part, .. } => for_last_parts.push(*last_part),
                Happening::Heat(_) | Happening::Audience(_) => {}
                Happening::Analytics(death) => {
                    let analytics = cluster.analytics.as_mut().unwrap();
                    analytics.die(&mut sim, &cluster.nodes, death.analytics);
                }
                Happening::Node(fault) => drop(cluster.inject(&mut sim, fault)),
            }
        }
        // Nothing may fail after the end.
        for_last_parts.retain(|trouble| sim.elapsed() + trouble.lasts() < end);
        if let Some(trouble) = for_last_parts.last() {
            let workers = cluster.workers.as_mut().unwrap();
            if let Some(worker) = workers.one_with_a_last_part(&cluster.nodes) {
                workers.inject(&mut sim, &cluster.nodes, worker, *trouble);
                for_last_parts.pop();
            }
        }
        if report.is_none() && sim.elapsed() >= end {
            let workers = cluster.workers.as_ref().unwrap();
            let turned = cluster.analytics.as_ref().map(Analytics::turned);
            let turned = turned.unwrap_or_default();
            let log_stops = log.as_ref().is_some_and(|log| log.is_away());
            report = Some(Report {
                jobs: workers.ledger.borrow().counts(),
                extra: extra.get(),
                turned,
                hot_without_log: if log_stops { turned.hot } else { 0 },
                ..Report::default()
            });
            cluster.end_faults();
        }
        let fewest = fewest.get();
        assert!(
            fewest >= safe,
            "rule 4: only {fewest} nodes have a live chunk"
        );
        assert!(sim.elapsed() < end + PATIENCE * 3, "the run does not end");
    }
    Report {
        watched: watched.get(),
        answers: answers.get(),
        sent: log.map(|log| log.segments()).unwrap_or_default(),
        ..report.unwrap_or_default()
    }
}

/// Every video ends as its tools decide, and shows the right bytes. A job that was given up because
/// of the faults gets another chance. Returns those that can be watched.
async fn check_the_videos(
    env: &Env,
    nodes: &[Rc<Node>],
    fates: Fates,
    uploaded: &[(VideoInfo, u64)],
) -> Vec<VideoId> {
    let start = env.clock.instant();
    loop {
        let mut leaders = nodes.iter().filter(|node| node.leads());
        if let Some((now, state)) = leaders.find_map(|node| Some((node.now(), node.state()?))) {
            if let Some(video) = unfairly_failed(&state, fates) {
                let request_id = RequestId::from_bytes(env.random_bytes());
                let change = Change::StartProcessing { video_id: video };
                let ask = async move |node: &Running| node.group.propose(request_id, change).await;
                let _ = env.timeout(SOON, nodes[0].ask(ask)).await;
                continue;
            }
            if state.jobs().next().is_none() {
                break;
            }
            let waits = |queued: &QueuedJob| match queued.state {
                JobState::Waiting { not_before } => Some(not_before > now),
                JobState::Running { .. } => None,
            };
            let waits: Option<Vec<_>> = state.jobs().map(waits).collect();
            // A leader takes each jump for a pause, so only if a job has to wait.
            if waits.is_some_and(|waits| waits.contains(&true)) {
                nodes.iter().for_each(|node| node.pass_time(LONGEST_WAIT));
            }
        }
        let waited = env.clock.instant() - start;
        assert!(
            waited < TIME_FOR_JOBS,
            "some jobs are left after {waited:?}"
        );
        env.clock.sleep(SOON / 5).await;
    }
    // A viewer may ask a node that has not heard of the last version yet.
    let state = Clients::new(nodes.to_vec()).settle().await;
    let mut watchable = Vec::new();
    for video in state.videos() {
        if !video.kind.is_video() {
            continue;
        }
        let original = video.original.id();
        let record = state.processing(video.id).unwrap();
        let made = match (fates.expected(original), &record.progress) {
            (Expected::NoPlan, Progress::Unplanned) | (Expected::Refused, Progress::Refused(_)) => {
                continue;
            }
            (Expected::Made(made), Progress::Planned(planned)) => {
                check_what_was_made(&made, planned);
                made
            }
            (Expected::NoPlan | Expected::Refused | Expected::Made(_), progress) => {
                panic!("{:?} has become {progress:?}", video.id)
            }
        };
        if uploaded.iter().any(|(uploaded, _)| uploaded.id == video.id)
            && let Some(quality) = made.qualities.keys().next_back()
        {
            let watched = watch(env, video.id, original, *quality).await;
            assert!(watched.is_some(), "{:?} cannot be watched", video.id);
            watchable.push(video.id);
        }
    }
    watchable
}

fn unfairly_failed(state: &State, fates: Fates) -> Option<VideoId> {
    let videos = state.videos();
    let video = videos.iter().find(|video| {
        let record = state.processing(video.id);
        record.is_some_and(|record| {
            let mut failed = record.failed.values();
            failed.any(|failed| fates.of(&failed.job) == Fate::Works)
        })
    });
    video.map(|video| video.id)
}

fn check_what_was_made(made: &Made, planned: &Planned) {
    let newest = planned.versions.values().next_back();
    let shown = newest.map(|version| version.qualities.clone());
    let expected: BTreeSet<_> = made.qualities.keys().copied().collect();
    assert_eq!(shown.unwrap_or_default(), expected);
    if let Some(newest) = newest {
        assert_eq!(newest.has_sound, made.sound.is_some());
    }
    match (&made.sound, &planned.sound) {
        (Some(job), Some(sound)) => assert!(is_made_from(job, sound), "the sound"),
        (expected, sound) => assert_eq!(expected.is_some(), sound.is_some()),
    }
    for (quality, jobs) in &made.qualities {
        let parts = &planned.parts[quality];
        assert!(parts.keys().copied().eq(0..jobs.len() as u32), "{quality}");
        let mut parts = jobs.iter().zip(parts.values());
        assert!(
            parts.all(|(job, part)| is_made_from(job, part)),
            "{quality}"
        );
    }
}

/// `VIDEO_MISTAKE` plants a mistake, to find a run that exposes it.
#[test]
fn every_video_is_made_whoever_fails() {
    let planted = Planted::from_env();
    let all = Mutex::new(Report::default());
    let check = || {
        runs::check("leases", 0..40, draw, |drawn| {
            let report = run(drawn, planted);
            let mut all = all.lock().unwrap();
            *all = *all + report;
        })
    };
    let runs = panic::catch_unwind(AssertUnwindSafe(check));
    let Report {
        jobs: counts,
        watched,
        answers,
        extra,
        sent,
        turned,
        hot_without_log,
    } = all.into_inner().unwrap();
    println!("Between the faults: {counts:?}, and {watched} videos were watched");
    println!("{answers:?}, {extra:?}, {sent:?}, {turned:?}");
    println!("{hot_without_log} of them turned hot before the log stopped for good");
    let runs = runs.unwrap_or_else(|failed| panic::resume_unwind(failed));
    let limit = runs as u32 / 8;
    assert!(runs < 40 || counts.are_all_above(limit), "{counts:?}");
    assert!(runs < 40 || answers.are_all_above(limit), "{answers:?}");
    assert!(runs < 40 || extra.are_all_above(limit), "{extra:?}");
    assert!(runs < 40 || sent.are_all_above(limit), "{sent:?}");
    assert!(runs < 40 || turned.are_all_above(limit), "{turned:?}");
    assert!(runs < 40 || hot_without_log > limit, "{hot_without_log}");
    assert!(runs < 40 || watched > runs as u32 / 4, "{watched}");
}

/// In a process of its own, because each of them reads the name of its run.
#[test]
fn every_planted_mistake_about_hot_videos_is_caught() {
    let mistakes = [
        (Mistake::CoolWithoutAsking, "rule 4"),
        (Mistake::RankByHeat, "a moved copy is left"),
    ];
    runs::on_every_core(&mistakes, |(mistake, symptom)| {
        let name = serde_json::to_value(mistake).unwrap();
        crate::check_mistake(MAIN_TEST, name.as_str().unwrap(), symptom);
    });
}

/// The log is not part of the simulated network. If a gateway waited for it, even for a
/// millisecond, the later messages of the run would change. So the trace has to be the same without
/// a log, with one that is always away, and with one that comes and goes.
#[test]
fn a_run_is_the_same_with_and_without_the_log() {
    let seeds: Vec<u64> = runs::chosen_seeds().unwrap_or(0..8).collect();
    let all = Mutex::new(Sent::default());
    runs::on_every_core(&seeds, |&seed| {
        let away = vec![faults::LOG_AWAY];
        let (without, _) = trace_with_audience(seed, Vec::new(), None);
        for log in [away, coming_and_going(&draw_failures(seed))] {
            let (with, sent) = trace_with_audience(seed, log, None);
            assert_eq!(first_difference(&without, &with), None, "seed {seed}");
            let mut all = all.lock().unwrap();
            *all = *all + sent;
        }
    });
    let all = all.into_inner().unwrap();
    println!("{all:?}");
    assert!(seeds.len() < 8 || all.are_all_above(8), "{all:?}");
}

#[test]
fn a_gateway_that_waits_for_the_log_changes_the_run() {
    let seeds: Vec<u64> = runs::chosen_seeds().unwrap_or(0..2).collect();
    let mistake = Some(video_gateway::Mistake::WaitForLog);
    runs::on_every_core(&seeds, |&seed| {
        let works = vec![faults::LOG_STARTS];
        let (without, _) = trace_with_audience(seed, Vec::new(), None);
        let (waits, _) = trace_with_audience(seed, works, mistake);
        assert_ne!(first_difference(&without, &waits), None, "seed {seed}");
    });
}

/// Every second, because most videos are only finished late. It is away in the end.
fn coming_and_going(failures: &[Happening]) -> Vec<Fault> {
    let end = failures.iter().map(Happening::end).max().unwrap();
    let changes = [Event::StartLog, Event::StopLog].into_iter().cycle();
    let changes = (0..end.as_secs()).map(Duration::from_secs).zip(changes);
    let changes = changes.chain([(end, Event::StopLog)]);
    changes.map(|(at, event)| Fault { at, event }).collect()
}

fn trace_with_audience(
    seed: u64,
    log: Vec<Fault>,
    in_gateway: Option<video_gateway::Mistake>,
) -> (Vec<String>, Sent) {
    let faults = draw_with_audience(seed, log);
    let planted = Planted {
        in_gateway,
        ..Planted::default()
    };
    let sent = Cell::new(Sent::default());
    let trace = trace::of(|| sent.set(run(&Run { seed, faults }, planted).sent));
    (trace, sent.get())
}

fn first_difference(one: &[String], other: &[String]) -> Option<usize> {
    let mut pairs = one.iter().zip(other);
    let differs = pairs.position(|(one, other)| one != other);
    differs.or_else(|| (one.len() != other.len()).then(|| one.len().min(other.len())))
}

#[test]
fn a_gateway_that_waits_for_the_log_is_caught() {
    crate::check_mistake(MAIN_TEST, "wait_for_log", "rule 7");
}

#[test]
fn a_seed_always_gives_the_same_leases() {
    // The second eight have the analytics node.
    let usual = || (0..5).chain(8..10).collect();
    let seeds: Vec<u64> = runs::chosen_seeds().map_or_else(usual, Iterator::collect);
    runs::on_every_core(&seeds, |&seed| {
        let drawn = Run {
            seed,
            faults: draw(seed),
        };
        let json = serde_json::to_string(&drawn).unwrap();
        let read: Run<Happening> = serde_json::from_str(&json).unwrap();
        assert_eq!(drawn, read);
        let [first, second] =
            [drawn, read].map(|drawn| trace::of(|| run(&drawn, Planted::default())));
        let pairs = first.iter().zip(&second);
        let differs = pairs.clone().find(|(first, second)| first != second);
        assert_eq!(differs, None, "seed {seed}");
        assert_eq!(first.len(), second.len(), "seed {seed}");
    });
}

#[test]
fn hours_and_failures_are_drawn_often_enough() {
    let drawn: Vec<_> = (0..200).flat_map(draw).collect();
    let is_long = |happening: &&Happening| match happening {
        Happening::Worker { trouble, .. } => trouble.lasts() > LEASE_OVER,
        Happening::Update { .. }
        | Happening::LastPart { .. }
        | Happening::Heat(_)
        | Happening::Audience(_)
        | Happening::Analytics(_) => false,
        Happening::Node(fault) => matches!(fault.event, Event::PassTime(time) if time > HOUR * 24),
    };
    let long = drawn.iter().filter(is_long).count();
    assert!(long > 200, "{long}");
}
