//! The node that counts viewers and plays, and decides from them which videos are hot.

use std::{
    cell::Cell,
    collections::BTreeMap,
    error::Error,
    io::ErrorKind,
    net::Ipv4Addr,
    num::NonZeroU32,
    ops::{Add, Range},
    path::Path,
    rc::Rc,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{Stream, stream};
use http_body_util::BodyExt;
use hyper::{Method, StatusCode, body::Bytes};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tracing::subscriber::{NoSubscriber, with_default};
use turmoil::Sim;
use video_analytics::{AnalyticsNode, Thresholds};
use video_cli::Load;
use video_env::{
    Connection, Env,
    sim::{Fault as DiskFault, SimDisk},
};
use video_meta::RemoteGroup;
use video_rpc::{KnownMap, serve_analytics};
use video_sim::{CrashKind, dice::Dice, millis};
use video_types::{
    Change, Heat, Metadata, NodeId, Outcome, Processing, Reply, RequestId, Upload, UploadId, Video,
    VideoId, api::VideoAnalytics,
};

use super::{audience::Audience, cuts::Cuts};
use crate::{
    faults::{self, Crash, Event, Fault, LAST},
    nodes::{FIVE, Node, addresses},
    repair::SOON,
    run_log::RunLog,
    uploads::Putter,
};

const HOST: &str = "analytics";
const PORT: u16 = 9000;
/// Where gateways ask.
pub const ADDRESS: &str = "analytics:9000";
const FOLDER: &str = "/counts";
/// The same as in `demo.env`.
const THRESHOLDS: Thresholds = Thresholds {
    hot: 5,
    averaged: 2,
    quiet: 2,
    cool_after: 6,
};
/// It asks a log that was away every five seconds, and a report takes a moment to arrive.
const TIME_TO_COUNT: Duration = Duration::from_secs(15);

/// The node dies at that moment. A run without any of these has no such node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Death {
    #[serde(with = "millis")]
    pub at: Duration,
    pub analytics: Crash,
}

/// By then, most videos are made. Nobody uploads or deletes any more in these runs, or few videos
/// would stay hot for long enough to cool.
pub const CLIENTS_LEAVE: Duration = Duration::from_secs(40);
const VIEWERS_COME: Range<u64> = 20_000..25_000;
const VIEWERS_LEAVE: Range<u64> = 55_000..65_000;

/// A video turns hot within 20 seconds, and cools after a minute without viewers. So these runs go
/// on for much longer than the others, and nodes still fail while extra copies are made and later
/// deleted.
pub fn draw(seed: u64) -> (Vec<Fault>, Vec<Death>) {
    let dice = Dice::new(seed.rotate_left(60));
    let draw_crash = || Crash {
        kind: *dice.pick(&[CrashKind::Kill, CrashKind::PowerCut]),
        down: dice.millis(0..4_000),
    };
    let deaths = [3_000..15_000, 35_000..60_000, 80_000..110_000].map(|at| Death {
        at: dice.millis(at),
        analytics: draw_crash(),
    });
    let crashes = [40_000..70_000, 120_000..135_000, 138_000..143_000].map(|at| Fault {
        at: dice.millis(at),
        event: Event::Crash {
            node: *dice.pick(&FIVE),
            crash: draw_crash(),
        },
    });
    (crashes.into(), deaths.into())
}

/// One that is away from the start comes back, and one that stops halfway stops later. Otherwise the
/// node could hardly ever decide anything in these runs.
pub fn prolong(mut log: Vec<Fault>) -> Vec<Fault> {
    if let [_, stop] = &mut log[..] {
        stop.at += LAST * 3;
    }
    if log == [faults::LOG_AWAY] {
        log.push(Fault {
            at: LAST,
            event: Event::StartLog,
        });
    }
    log
}

/// More viewers than in the other runs, and each stays with a video for longer.
pub fn draw_audiences(seed: u64) -> Vec<Audience> {
    let dice = Dice::new(seed.rotate_left(32));
    let draw_audience = |_| Audience {
        at: dice.millis(VIEWERS_COME),
        viewers: NonZeroU32::MIN.saturating_add(dice.number(3..7) as u32),
        longest: dice.millis(15_000..30_000),
        leaves: dice.millis(VIEWERS_LEAVE),
    };
    (0..3).map(draw_audience).collect()
}

/// How many videos the node turned hot and cool.
#[derive(Debug, Clone, Copy, Default)]
pub struct Turned {
    pub hot: u32,
    pub cool: u32,
}

impl Turned {
    pub fn are_all_above(self, limit: u32) -> bool {
        let Self { hot, cool } = self;
        hot > limit && cool > limit
    }
}

impl Add for Turned {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            hot: self.hot + other.hot,
            cool: self.cool + other.cool,
        }
    }
}

/// What the players of each video told their gateways: at least what a gateway confirmed, at most
/// all of it.
#[derive(Default)]
pub struct Told(BTreeMap<VideoId, Reported>);

#[derive(Debug, Clone, Copy, Default)]
struct Reported {
    confirmed: Counted,
    all: Counted,
}

#[derive(Debug, Clone, Copy, Default)]
struct Counted {
    plays: u64,
    views: u64,
    stalls: u64,
}

impl Counted {
    fn add(&mut self, more: Self) {
        self.plays += more.plays;
        self.views += more.views;
        self.stalls += more.stalls;
    }

    fn is_above(self, limit: Self) -> bool {
        self.plays > limit.plays || self.views > limit.views || self.stalls > limit.stalls
    }
}

impl Told {
    pub fn note(&mut self, load: &Load) {
        let told = self.0.entry(load.video.id).or_default();
        for viewer in &load.viewers {
            let all = Counted {
                plays: viewer.plays as u64,
                views: u64::from(viewer.plays > 0),
                stalls: viewer.stalls.len() as u64,
            };
            told.all.add(all);
            // Nobody knows whether the view and the stalls were in a report that was lost.
            told.confirmed.add(match &viewer.unreported {
                None => all,
                Some(lost) => Counted {
                    plays: (viewer.plays - lost.plays) as u64,
                    ..Counted::default()
                },
            });
        }
    }

    fn of(&self, video: VideoId) -> Reported {
        self.0.get(&video).copied().unwrap_or_default()
    }
}

/// Counts what the hot list has taken from the node.
struct Watched {
    group: Arc<RemoteGroup>,
    turned: Arc<Mutex<Turned>>,
}

impl Metadata for Watched {
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome> {
        Box::pin(async move {
            let outcome = self.group.propose(request_id, change.clone()).await?;
            if let (Change::SetHot { heat, .. }, Outcome::HeatSet) = (change, &outcome) {
                let mut turned = self.turned.lock().unwrap();
                match heat {
                    Heat::Hot => turned.hot += 1,
                    Heat::Cool => turned.cool += 1,
                }
            }
            Ok(outcome)
        })
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        self.group.video(id)
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        self.group.videos()
    }

    fn processing(&self, id: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        self.group.processing(id)
    }

    fn upload(&self, id: UploadId) -> Reply<'_, Option<Upload>> {
        self.group.upload(id)
    }
}

struct Machine {
    seed: u64,
    disk: SimDisk,
    log: Arc<RunLog>,
    starts: Cell<u64>,
    down: Cell<Duration>,
    turned: Arc<Mutex<Turned>>,
    stops: Notify,
    has_stopped: Notify,
}

impl Machine {
    async fn live(&self) -> Result<(), Box<dyn Error>> {
        // With the same random numbers, the ticks from before a restart would pass for new ones.
        self.starts.set(self.starts.get() + 1);
        let seed = self.seed.rotate_left(48) ^ (200 + self.starts.get());
        let env = Env::simulated(seed, self.disk.clone());
        env.clock.sleep(self.down.get()).await;
        let folder = Path::new(FOLDER);
        match env.disk.create_dir(folder) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            created => created?,
        }
        env.disk.sync_dir(Path::new("/"))?;

        let map = Arc::new(KnownMap::new(env.clone()));
        let group = RemoteGroup::new(env.clone(), &addresses(), Arc::clone(&map))?;
        let group = Arc::new(group);
        let metadata = Watched {
            group: Arc::clone(&group),
            turned: Arc::clone(&self.turned),
        };
        let connections = accept(&env).await?;
        let node = Arc::new(AnalyticsNode::new(
            env,
            Arc::clone(&self.log) as Arc<_>,
            Arc::new(metadata),
            map,
            folder.into(),
            THRESHOLDS,
        ));
        let answers = Arc::clone(&node) as Arc<_>;
        let counting = async {
            node.run(self.stops.notified()).await;
            self.has_stopped.notify_one();
            std::future::pending().await
        };
        tokio::select! {
            never = group.keep_asking_for_news() => never,
            never = counting => never,
            served = serve_analytics(connections, answers, std::future::pending()) => Ok(served?),
        }
    }
}

async fn accept(env: &Env) -> std::io::Result<impl Stream<Item = Connection> + use<>> {
    let address = (Ipv4Addr::UNSPECIFIED, PORT).into();
    let listener = env.network.listen(address).await?;
    Ok(stream::unfold(listener, |listener| async {
        let (connection, _) = listener.accept().await.unwrap();
        Some((connection, listener))
    }))
}

pub struct Analytics {
    machine: Rc<Machine>,
    cuts: Cuts,
}

impl Analytics {
    pub fn start(sim: &mut Sim<'_>, seed: u64, log: &Arc<RunLog>) -> Self {
        let machine = Rc::new(Machine {
            seed,
            disk: SimDisk::new(),
            log: Arc::clone(log),
            starts: Cell::default(),
            down: Cell::default(),
            turned: Arc::default(),
            stops: Notify::new(),
            has_stopped: Notify::new(),
        });
        let living = Rc::clone(&machine);
        sim.host(HOST, move || {
            let machine = Rc::clone(&living);
            async move { machine.live().await }
        });
        Self {
            machine,
            cuts: Cuts::default(),
        }
    }

    pub fn turned(&self) -> Turned {
        *self.machine.turned.lock().unwrap()
    }

    /// Asks the node to decide nothing any more. It still answers.
    pub fn stop(&self) -> impl Future<Output = ()> + use<> {
        let machine = Rc::clone(&self.machine);
        async move {
            machine.stops.notify_one();
            machine.has_stopped.notified().await;
        }
    }

    /// Call this after every step.
    pub fn step(&mut self, sim: &Sim<'_>) {
        self.cuts.end(sim);
    }

    /// Call this right before a node dies. A cut that lasts for no time ends with the next step.
    pub fn lose(&mut self, sim: &Sim<'_>, node: NodeId, lasts: Duration) {
        self.cuts.cut(sim, HOST, node, sim.elapsed() + lasts);
    }

    pub fn die(&mut self, sim: &mut Sim<'_>, nodes: &[Rc<Node>], crash: Crash) {
        let machine = &self.machine;
        machine.down.set(crash.down);
        machine.disk.break_after(0, DiskFault::Stop);
        let silence = match crash.kind {
            CrashKind::Kill => Duration::ZERO,
            CrashKind::PowerCut => crash.down,
        };
        self.cuts.silence(sim, HOST, nodes, silence);
        with_default(NoSubscriber::default(), || {
            if crash.kind == CrashKind::PowerCut {
                sim.crash(HOST);
            }
            sim.bounce(HOST);
        });
        machine.disk.repair();
    }
}

/// Nothing counts twice, and nothing is lost if the log always works. Without the log, the numbers
/// may be missing, but each gateway has to say so soon.
pub async fn check_the_counts(
    env: &Env,
    nodes: &[Rc<Node>],
    told: &Told,
    videos: &[VideoId],
    log_always_works: bool,
) {
    for (number, video) in videos.iter().enumerate() {
        let putter = Putter {
            env: env.clone(),
            gateway: nodes[number % nodes.len()].id,
        };
        let expected = told.of(*video);
        let start = env.clock.instant();
        loop {
            let counted = env.timeout(SOON, counted(&putter, *video)).await.unwrap();
            let is_too_high = counted.is_some_and(|counted| counted.is_above(expected.all));
            assert!(!is_too_high, "{video}: {counted:?}, not {expected:?}");
            let is_enough = |counted| !expected.confirmed.is_above(counted);
            if !log_always_works || counted.is_some_and(is_enough) {
                break;
            }
            let waited = env.clock.instant() - start;
            assert!(
                waited < TIME_TO_COUNT,
                "{video}: {counted:?}, not {expected:?}"
            );
            env.clock.sleep(Duration::from_millis(200)).await;
        }
    }
}

/// `None` if the node cannot tell.
async fn counted(putter: &Putter, video: VideoId) -> Option<Counted> {
    let path = format!("/v1/videos/{video}/analytics");
    let answer = putter.send(Method::GET, &path, Bytes::new()).await;
    match answer.status() {
        StatusCode::OK => {
            let body = answer.into_body().collect().await.unwrap().to_bytes();
            let analytics: VideoAnalytics = serde_json::from_slice(&body).unwrap();
            Some(Counted {
                plays: analytics.plays.iter().sum(),
                views: analytics.totals.views,
                stalls: analytics.totals.stalls,
            })
        }
        status => {
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            None
        }
    }
}
