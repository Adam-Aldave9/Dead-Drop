//! The whole role against the log in memory: it is killed, its disk fails, and the log goes away.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    path::Path,
    rc::Rc,
    sync::{Arc, Mutex},
    time::Duration,
};

use reel_analytics::{AnalyticsNode, Thresholds};
use reel_env::{
    Env,
    sim::{Fault, SimDisk},
};
use reel_events::{Faults, MemoryLog};
use reel_rpc::KnownMap;
use reel_sim::trace::logged;
use reel_types::{
    Change, ClusterEvent, Event, EventLog, EventNumber, Heat, HotList, LogPosition, Logged,
    Metadata, News, NodeId, Outcome, PlaybackEvent, Processing, Quality, Reply, RequestId,
    SessionId, StoreError, TimeWindow, Upload, UploadId, Video, VideoId,
};
use turmoil::Sim;

const ROOT: &str = "/data";
const SECOND: Duration = Duration::from_secs(1);
const VIDEO: VideoId = VideoId::from_bytes([1; 16]);
const NOBODY_WATCHES: VideoId = VideoId::from_bytes([2; 16]);
const VIEWERS: u8 = 3;
/// Three viewers are enough for a hot video, and nobody has to leave for long.
const FEW: Thresholds = Thresholds {
    hot: 3,
    averaged: 2,
    quiet: 1,
    cool_after: 6,
};

/// What the page would have shown at some second.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Shown {
    second: u64,
    /// `None` without an answer.
    viewers: Option<u64>,
    plays: Option<u64>,
    cluster_events: Option<usize>,
}

/// The part of the metadata that proposals reach.
#[derive(Default)]
struct HotVideos(Mutex<Hot>);

#[derive(Default)]
struct Hot {
    list: HotList,
    windows: BTreeMap<VideoId, TimeWindow>,
    /// How many videos can be hot, if not as many as usual.
    room: Option<usize>,
    is_away: bool,
    proposals: Vec<Proposal>,
    requests: BTreeSet<RequestId>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Proposal {
    video: VideoId,
    heat: Heat,
    window: TimeWindow,
}

impl Hot {
    fn set(&mut self, proposal: Proposal) -> Outcome {
        let Proposal {
            video,
            heat,
            window,
        } = proposal;
        if self.windows.get(&video) >= Some(&window) {
            return Outcome::OutdatedWindow;
        }
        let room = self.room.unwrap_or(HotList::MOST_VIDEOS);
        match heat {
            Heat::Hot if self.list.videos.len() >= room => return Outcome::HotListFull,
            Heat::Hot => self.list.videos.insert(video),
            Heat::Cool => self.list.videos.remove(&video),
        };
        self.windows.insert(video, window);
        self.list.version = LogPosition::new(self.list.version.get() + 1);
        Outcome::HeatSet
    }
}

fn away<T>() -> Result<T, StoreError> {
    Err(StoreError::Unavailable("no node leads".into()))
}

impl Metadata for HotVideos {
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome> {
        let mut hot = self.0.lock().unwrap();
        assert!(hot.requests.insert(request_id));
        let Change::SetHot {
            video_id: video,
            heat,
            window,
        } = change
        else {
            return Box::pin(async { away() });
        };
        let proposal = Proposal {
            video,
            heat,
            window,
        };
        hot.proposals.push(proposal);
        let answer = if hot.is_away {
            away()
        } else {
            Ok(hot.set(proposal))
        };
        Box::pin(async { answer })
    }

    fn video(&self, _: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        Box::pin(async { away() })
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        Box::pin(async { away() })
    }

    fn processing(&self, _: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        Box::pin(async { away() })
    }

    fn upload(&self, _: UploadId) -> Reply<'_, Option<Upload>> {
        Box::pin(async { away() })
    }
}

struct World {
    sim: Sim<'static>,
    log: Arc<MemoryLog>,
    metadata: Arc<HotVideos>,
    /// These have three viewers each.
    watched: Rc<RefCell<Vec<VideoId>>>,
    disk: SimDisk,
    shown: Rc<RefCell<Vec<Shown>>>,
    seconds: u64,
}

impl World {
    /// Three viewers get and play a segment every 5 seconds, for as long as the world goes on.
    fn new(thresholds: Thresholds) -> Self {
        let mut sim = reel_sim::builder(1)
            .simulation_duration(Duration::from_secs(3_600))
            .build();
        let disk = SimDisk::new();
        let slow = Faults {
            longest_delay: SECOND * 2,
            ..Faults::default()
        };
        let log = MemoryLog::new(Env::simulated(1, SimDisk::new()), slow);
        let log = Arc::new(log);
        let shown = Rc::new(RefCell::new(Vec::new()));

        let metadata = Arc::new(HotVideos::default());
        let watched = Rc::new(RefCell::new(vec![VIDEO]));

        let (events, env) = (Arc::clone(&log), Env::simulated(2, SimDisk::new()));
        let videos = Rc::clone(&watched);
        sim.client("gateway", async move {
            for segment in 0.. {
                let videos = videos.borrow().clone();
                for event in videos.iter().flat_map(|video| events_of(*video, segment)) {
                    let bytes = event.to_bytes()?;
                    events.offer(PlaybackEvent::TOPIC, event.target(), bytes);
                }
                let event = Logged {
                    number: EventNumber {
                        position: LogPosition::new(u64::from(segment)),
                        place: 0,
                    },
                    at: env.clock.now(),
                    change: ClusterEvent::VideoHot { video: VIDEO },
                };
                events.offer(
                    Logged::<ClusterEvent>::TOPIC,
                    event.target(),
                    event.to_bytes()?,
                );
                env.clock.sleep(SECOND * 5).await;
            }
            Ok(())
        });

        let host_metadata = Arc::clone(&metadata);
        let (host_log, host_disk, host_shown) = (Arc::clone(&log), disk.clone(), Rc::clone(&shown));
        // With the same random numbers, the ticks from before a restart would pass for new ones.
        let starts = Cell::new(0);
        sim.host("analytics", move || {
            starts.set(starts.get() + 1);
            let env = Env::simulated(100 + starts.get(), host_disk.clone());
            let (log, shown) = (Arc::clone(&host_log), Rc::clone(&host_shown));
            let metadata = Arc::clone(&host_metadata);
            async move {
                if env.disk.read_dir(Path::new(ROOT)).is_err() {
                    env.disk.create_dir(Path::new(ROOT))?;
                    env.disk.sync_dir(Path::new("/"))?;
                }
                let map = Arc::new(KnownMap::new(env.clone()));
                let analytics = AnalyticsNode::new(
                    env.clone(),
                    log,
                    Arc::clone(&metadata) as Arc<_>,
                    Arc::clone(&map),
                    ROOT.into(),
                    thresholds,
                );
                tokio::select! {
                    () = analytics.run() => {}
                    () = watch(&env, &analytics, &shown) => {}
                    () = hear(&env, &metadata, &map) => {}
                }
                Ok(())
            }
        });
        Self {
            sim,
            log,
            metadata,
            watched,
            disk,
            shown,
            seconds: 0,
        }
    }

    /// Returns what was shown meanwhile.
    fn run(&mut self, seconds: u64) -> Vec<Shown> {
        let first = self.shown.borrow().len();
        self.seconds += seconds;
        while self.sim.elapsed().as_secs() < self.seconds {
            self.sim.step().unwrap();
        }
        self.shown.borrow()[first..].to_vec()
    }

    fn restart(&mut self) {
        self.sim.crash("analytics");
        self.sim.bounce("analytics");
    }

    /// Since the last call.
    fn proposals(&self) -> Vec<Proposal> {
        std::mem::take(&mut self.metadata.0.lock().unwrap().proposals)
    }

    fn hot(&self) -> BTreeSet<VideoId> {
        self.metadata.0.lock().unwrap().list.videos.clone()
    }

    fn has_no_number_that_went_back(&self) {
        let shown = self.shown.borrow();
        let plays: Vec<_> = shown.iter().filter_map(|shown| shown.plays).collect();
        assert!(plays.is_sorted(), "{plays:?}");
    }
}

fn events_of(video: VideoId, segment: u32) -> impl Iterator<Item = PlaybackEvent> {
    (0..VIEWERS).flat_map(move |viewer| {
        let session = SessionId::from_bytes([viewer; 16]);
        let sent = PlaybackEvent::SegmentSent {
            video,
            session,
            segment,
            quality: Quality::new(720),
            node: NodeId::new(1),
        };
        let played = PlaybackEvent::SegmentPlayed {
            video,
            session,
            segment,
        };
        [sent, played]
    })
}

async fn watch(env: &Env, analytics: &AnalyticsNode, shown: &RefCell<Vec<Shown>>) {
    loop {
        let viewers = analytics.viewers(&[VIDEO, NOBODY_WATCHES]).ok();
        assert!(viewers.as_ref().is_none_or(|viewers| viewers[1] == 0));
        let plays = analytics.plays(VIDEO).await.ok();
        shown.borrow_mut().push(Shown {
            second: turmoil::sim_elapsed().unwrap().as_secs(),
            viewers: viewers.map(|viewers| viewers[0]),
            plays: plays.map(|plays| plays.values().sum()),
            cluster_events: analytics.timeline().ok().map(|events| events.len()),
        });
        env.clock.sleep(SECOND).await;
    }
}

/// Checks in with the leader, as every node does.
async fn hear(env: &Env, metadata: &HotVideos, map: &KnownMap) {
    loop {
        map.hear(News {
            hot: metadata.0.lock().unwrap().list.clone(),
            ..News::default()
        });
        env.clock.sleep(SECOND).await;
    }
}

/// Three for each segment, with some seconds until they are saved.
fn is_complete(shown: &Shown) -> bool {
    let plays = |second: u64| (second / 5 + 1) * u64::from(VIEWERS);
    let expected = plays(shown.second.saturating_sub(4))..=plays(shown.second);
    shown.plays.is_some_and(|plays| expected.contains(&plays))
}

#[test]
fn a_node_that_is_killed_loses_no_plays_and_shows_no_number_that_is_too_low() {
    let mut world = World::new(Thresholds::default());
    let shown = world.run(200);
    assert_eq!(shown.last().unwrap().viewers, Some(3));
    assert!(shown[5..].iter().all(is_complete), "{shown:?}");
    for seconds in [100, 61, 33] {
        world.restart();
        let shown = world.run(seconds);
        assert_eq!(shown[0].viewers, None);
        let viewers: Vec<_> = shown.iter().filter_map(|shown| shown.viewers).collect();
        assert!(viewers.len() as u64 > seconds - 20, "{shown:?}");
        assert!(viewers.iter().all(|&viewers| viewers == 3), "{shown:?}");
        assert!(shown[5..].iter().all(is_complete), "{shown:?}");
    }
    world.has_no_number_that_went_back();
}

#[test]
fn a_node_without_the_log_still_shows_what_it_has_saved() {
    let mut world = World::new(Thresholds::default());
    let before = *world.run(150).last().unwrap();
    world.log.stop();
    world.restart();
    let shown = world.run(100);
    let last = shown.last().unwrap();
    assert_eq!(last.viewers, None);
    assert!(last.plays >= before.plays && before.plays.is_some());
    assert!(last.cluster_events >= Some(29));
    world.log.start();
    let shown = world.run(200);
    assert_eq!(shown.last().unwrap().viewers, Some(3));
    world.has_no_number_that_went_back();
}

#[test]
fn a_disk_that_keeps_failing_is_logged_once_and_costs_no_plays() {
    let lines = logged("reel_analytics=info", || {
        let mut world = World::new(Thresholds::default());
        world.run(100);
        world.disk.break_after(0, Fault::Stop);
        let shown = world.run(120);
        assert!(shown.iter().any(|shown| shown.plays.is_none()));
        world.disk.repair();
        let shown = world.run(100);
        assert!(is_complete(shown.last().unwrap()), "{shown:?}");
        assert_eq!(shown.last().unwrap().viewers, Some(3));
        world.has_no_number_that_went_back();
    });
    let count = |text: &str| lines.iter().filter(|line| line.contains(text)).count();
    assert_eq!(count("cannot save the counts"), 1, "{lines:?}");
    assert_eq!(count("saved again"), 1, "{lines:?}");
    assert_eq!(lines.len(), 2, "{lines:?}");
}

fn changes(proposals: &[Proposal]) -> Vec<(VideoId, Heat)> {
    let changes = proposals.iter().map(|made| (made.video, made.heat));
    changes.collect()
}

#[test]
fn a_watched_video_turns_hot_once_and_cools_once_after_everybody_has_left() {
    let mut world = World::new(FEW);
    world.run(60);
    assert_eq!(changes(&world.proposals()), [(VIDEO, Heat::Hot)]);
    assert_eq!(world.hot(), [VIDEO].into());
    world.restart();
    world.run(60);
    world.watched.borrow_mut().clear();
    world.run(50);
    assert_eq!(world.proposals(), []);
    world.run(60);
    assert_eq!(changes(&world.proposals()), [(VIDEO, Heat::Cool)]);
    world.restart();
    world.run(60);
    assert_eq!(world.proposals(), []);
    assert_eq!(world.hot(), [].into());
}

#[test]
fn a_lost_proposal_is_decided_again_for_the_next_window() {
    let lines = logged("reel_analytics=info", || {
        let mut world = World::new(FEW);
        world.metadata.0.lock().unwrap().is_away = true;
        world.run(100);
        let lost = world.proposals();
        assert!((6..=9).contains(&lost.len()), "{lost:?}");
        assert!(lost.iter().all(|made| made.heat == Heat::Hot));
        assert!(
            lost.windows(2)
                .all(|pair| pair[0].window.get() + 1 == pair[1].window.get())
        );
        assert_eq!(world.hot(), [].into());
        world.metadata.0.lock().unwrap().is_away = false;
        world.run(60);
        assert_eq!(changes(&world.proposals()), [(VIDEO, Heat::Hot)]);
    });
    let count = |text: &str| lines.iter().filter(|line| line.contains(text)).count();
    assert_eq!(count("cannot change the hot list"), 1, "{lines:?}");
    assert_eq!(count("changed the hot list"), 1, "{lines:?}");
    assert_eq!(lines.len(), 2, "{lines:?}");
}

#[test]
fn a_full_hot_list_costs_one_question_in_each_window_and_frees_its_places() {
    let more = [3, 4].map(|id| VideoId::from_bytes([id; 16]));
    let mut world = World::new(FEW);
    world.metadata.0.lock().unwrap().room = Some(1);
    world.run(60);
    assert_eq!(changes(&world.proposals()), [(VIDEO, Heat::Hot)]);
    world.watched.borrow_mut().extend(more);
    world.run(100);
    let refused = world.proposals();
    assert!((6..=9).contains(&refused.len()), "{refused:?}");
    assert!(refused.iter().all(|made| more.contains(&made.video)));
    assert_eq!(world.hot(), [VIDEO].into());
    world.watched.borrow_mut().remove(0);
    world.run(120);
    let hot = world.hot();
    assert!(hot.len() == 1 && !hot.contains(&VIDEO), "{hot:?}");
}
