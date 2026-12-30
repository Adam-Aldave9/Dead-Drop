//! The whole role against the log in memory: it is killed, its disk fails, and the log goes away.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    error::Error,
    future::pending,
    net::Ipv4Addr,
    path::Path,
    rc::Rc,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{Stream, stream};
use turmoil::Sim;
use video_analytics::{AnalyticsNode, Thresholds};
use video_env::{
    Connection, Env,
    sim::{Fault, SimDisk},
};
use video_events::{Faults, MemoryLog};
use video_rpc::{KnownMap, RemoteAnalytics, serve_analytics};
use video_sim::trace::logged;
use video_types::{
    Analytics, Change, ClusterEvent, ClusterId, Event, EventLog, EventNumber, Heat, HotList,
    LogPosition, Logged, Metadata, News, NodeId, Outcome, PlaybackEvent, Processing, Quality,
    Reply, RequestId, SessionId, StoreError, TimeWindow, Totals, Upload, UploadId, Video, VideoId,
    VideoStats,
};

const ROOT: &str = "/data";
const SECOND: Duration = Duration::from_secs(1);
const VIDEO: VideoId = VideoId::from_bytes([1; 16]);
const NOBODY_WATCHES: VideoId = VideoId::from_bytes([2; 16]);
const VIEWERS: u8 = 3;
const STALL: u32 = 40;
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
    asked: u32,
}

impl World {
    /// Three viewers get and play a segment every 5 seconds, for as long as the world goes on.
    fn new(thresholds: Thresholds) -> Self {
        let mut sim = video_sim::builder(1)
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
                    cluster: ClusterId::from_bytes([1; 16]),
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
                let connections = accept(&env).await;
                let analytics = AnalyticsNode::new(
                    env.clone(),
                    log,
                    Arc::clone(&metadata) as Arc<_>,
                    Arc::clone(&map),
                    ROOT.into(),
                    thresholds,
                );
                let analytics = Arc::new(analytics);
                let answers = Arc::clone(&analytics) as Arc<_>;
                tokio::select! {
                    () = analytics.run(pending()) => {}
                    () = watch(&env, &analytics, &shown) => {}
                    () = hear(&env, &metadata, &map) => {}
                    served = serve_analytics(connections, answers, pending()) => served?,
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
            asked: 0,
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

    /// What another node gets within two seconds.
    fn ask<T: 'static>(
        &mut self,
        question: impl AsyncFnOnce(&RemoteAnalytics) -> Result<T, StoreError> + 'static,
    ) -> Result<T, StoreError> {
        let answer = Rc::new(RefCell::new(None));
        let (env, asked) = (Env::simulated(4, SimDisk::new()), Rc::clone(&answer));
        self.asked += 1;
        self.sim
            .client(format!("asker-{}", self.asked), async move {
                let analytics = RemoteAnalytics::new(env, "analytics:9000")?;
                *asked.borrow_mut() = Some(question(&analytics).await);
                Ok(())
            });
        self.run(3);
        answer.take().unwrap()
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

/// Every viewer stalls in every segment, and the first one saves the file at the start.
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
        let stalled = PlaybackEvent::Stall {
            video,
            session,
            segment,
            millis: STALL,
        };
        let started = PlaybackEvent::Started { video, session };
        let started = (segment == 0).then_some(started);
        let downloaded = PlaybackEvent::Downloaded { video };
        let downloaded = (segment == 0 && viewer == 0).then_some(downloaded);
        let first = started.into_iter().chain(downloaded);
        first.chain([sent, played, stalled])
    })
}

/// If every viewer has played these and nothing is missing.
fn complete(plays: BTreeMap<u32, u64>, viewers: Option<u64>) -> VideoStats {
    let stalls = plays.values().sum();
    VideoStats {
        viewers,
        totals: Totals {
            views: VIEWERS.into(),
            stalls,
            stalled_millis: stalls * u64::from(STALL),
            downloads: 1,
        },
        plays,
    }
}

async fn accept(env: &Env) -> impl Stream<Item = Connection> + use<> {
    let address = (Ipv4Addr::UNSPECIFIED, 9000).into();
    let listener = env.network.listen(address).await.unwrap();
    stream::unfold(listener, |listener| async {
        let (connection, _) = listener.accept().await.unwrap();
        Some((connection, listener))
    })
}

async fn watch(env: &Env, analytics: &AnalyticsNode, shown: &RefCell<Vec<Shown>>) {
    loop {
        let viewers = analytics.viewers(vec![VIDEO, NOBODY_WATCHES]);
        let viewers = viewers.await.unwrap();
        assert!(viewers.as_ref().is_none_or(|viewers| viewers[1] == 0));
        let stats = analytics.stats(VIDEO).await.ok().flatten();
        let cluster_events = analytics.timeline().await.unwrap();
        shown.borrow_mut().push(Shown {
            second: turmoil::sim_elapsed().unwrap().as_secs(),
            viewers: viewers.map(|viewers| viewers[0]),
            plays: stats.map(|stats| stats.plays.values().sum()),
            cluster_events: cluster_events.map(|events| events.len()),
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
    let lines = logged("video_analytics=info", || {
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
    let lines = logged("video_analytics=info", || {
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

#[test]
fn another_node_gets_the_same_answers_or_none() {
    let mut world = World::new(Thresholds::default());
    // Every 5 seconds there are new events. After 3 more they have arrived and are saved.
    world.run(151);
    let videos = || vec![NOBODY_WATCHES, VIDEO];
    let viewers = world.ask(async move |node| node.viewers(videos()).await);
    assert_eq!(viewers.unwrap(), Some(vec![0, 3]));
    let stats = world.ask(async |node| node.stats(VIDEO).await);
    let stats = stats.unwrap().unwrap();
    assert_eq!(stats, complete(stats.plays.clone(), Some(3)));
    let plays = stats.plays;
    assert!(plays.len() >= 30, "{plays:?}");
    assert!(plays.keys().copied().eq(0..plays.len() as u32));
    assert!(plays.values().all(|&plays| plays == 3), "{plays:?}");
    let nothing = world.ask(async |node| node.stats(NOBODY_WATCHES).await);
    let nobody = VideoStats {
        viewers: Some(0),
        ..VideoStats::default()
    };
    assert_eq!(nothing.unwrap(), Some(nobody));
    let events = world.ask(async |node| node.timeline().await);
    let events = events.unwrap().unwrap();
    assert!(events.len() >= 30, "{events:?}");
    let positions = events.iter().map(|event| event.number.position.get());
    assert!(positions.eq(0..events.len() as u64));

    world.run(1);
    world.log.stop();
    world.restart();
    let viewers = world.ask(async move |node| node.viewers(videos()).await);
    assert_eq!(viewers.unwrap(), None);
    // Only the viewers of this moment are missing.
    let still = world.ask(async |node| node.stats(VIDEO).await);
    let still = still.unwrap().unwrap();
    assert_eq!(still, complete(still.plays.clone(), None));
    assert!(still.plays.len() >= plays.len());

    world.sim.crash("analytics");
    let gone = world.ask(async |node| node.timeline().await);
    assert!(matches!(gone, Err(StoreError::Unavailable(_))), "{gone:?}");
}

/// Runs a node for this long, while three viewers get two segments a second. If the disk fails, it
/// does so while the node stops, after this many calls. Then another node goes on from its file.
fn stop_after(time: Duration, disk_calls: Option<u64>) {
    let slow = SECOND * 7 / 10;
    let mut sim = video_sim::builder(1)
        .simulation_duration(SECOND * 60)
        .build();
    sim.client("node", async move {
        let disk = SimDisk::new();
        let env = |seed| Env::simulated(seed, disk.clone()).with_busy_threads(slow);
        env(1).disk.create_dir(Path::new(ROOT))?;
        env(1).disk.sync_dir(Path::new("/"))?;
        let faults = Faults {
            longest_delay: SECOND / 5,
            ..Faults::default()
        };
        let log = Arc::new(MemoryLog::new(Env::simulated(2, SimDisk::new()), faults));
        let clock = env(1).clock;
        let start = |env: Env| {
            let map = Arc::new(KnownMap::new(env.clone()));
            let metadata = Arc::<HotVideos>::default();
            let log = Arc::clone(&log) as Arc<_>;
            AnalyticsNode::new(env, log, metadata, map, ROOT.into(), FEW)
        };
        let count = async |node: &AnalyticsNode| {
            let stats = node.stats(VIDEO).await.unwrap().unwrap();
            stats.plays.values().sum::<u64>()
        };

        let sent = Cell::new(0);
        let send = async {
            for segment in 0.. {
                for event in events_of(VIDEO, segment) {
                    log.offer(PlaybackEvent::TOPIC, event.target(), event.to_bytes()?);
                }
                sent.set(sent.get() + u64::from(VIEWERS));
                clock.sleep(SECOND / 2).await;
            }
            Ok::<_, Box<dyn Error>>(())
        };
        let before = Cell::new(0);
        let shutdown = async {
            clock.sleep(time - SECOND / 5).await;
            before.set(sent.get());
            clock.sleep(SECOND / 5).await;
            if let Some(calls) = disk_calls {
                disk.break_after(calls, Fault::Stop);
            }
        };
        let node = start(env(3));
        tokio::select! {
            () = node.run(shutdown) => {}
            sent = send => sent?,
        }
        if disk_calls.is_none() {
            let saved = count(&node).await;
            assert!((before.get()..=sent.get()).contains(&saved), "{saved}");
        }
        drop(node);
        disk.repair();

        let node = start(env(4));
        node.run(clock.sleep(SECOND * 15)).await;
        assert_eq!(count(&node).await, sent.get());
        let stats = node.stats(VIDEO).await.unwrap().unwrap();
        assert_eq!(stats, complete(stats.plays.clone(), stats.viewers));
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn a_clean_stop_saves_the_last_counts() {
    for time in (12_000..15_000).step_by(130) {
        stop_after(Duration::from_millis(time), None);
    }
}

#[test]
fn a_disk_that_fails_during_the_stop_costs_no_counts_and_repeats_none() {
    for time in (12_000..14_000).step_by(410) {
        for calls in 0..15 {
            stop_after(Duration::from_millis(time), Some(calls));
        }
    }
}
