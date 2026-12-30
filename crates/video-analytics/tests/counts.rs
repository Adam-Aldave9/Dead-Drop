#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use bytes::Bytes;
use proptest::prelude::*;
use video_analytics::{Counts, Decision, InvalidThresholds, Thresholds, WINDOW};
use video_types::{
    AnalyticsId, Event, Heat, NodeId, Offset, Partition, PlaybackEvent, Quality, Record, SessionId,
    TimeWindow, Timestamp, Totals, VideoId,
};

const FIRST: Partition = Partition::new(0);
const SECOND: Duration = Duration::from_secs(1);
const MINUTE: Duration = Duration::from_secs(60);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);
/// Low enough for random events to reach them.
const LOW: Thresholds = Thresholds {
    hot: 3,
    averaged: 3,
    quiet: 2,
    cool_after: 4,
};
const DEMO: Thresholds = Thresholds {
    hot: 5,
    averaged: 2,
    quiet: 2,
    cool_after: 6,
};
const VIDEOS: u8 = 3;

fn start() -> Timestamp {
    Timestamp::from_millis(1_800_000_000_000)
}

fn video(id: u8) -> VideoId {
    VideoId::from_bytes([id; 16])
}

fn session(id: u32) -> SessionId {
    let mut bytes = [0; 16];
    bytes[..4].copy_from_slice(&id.to_be_bytes());
    SessionId::from_bytes(bytes)
}

fn analytics(id: u8) -> AnalyticsId {
    AnalyticsId::from_bytes([id; 16])
}

fn sent(to: u32, of: u8) -> PlaybackEvent {
    PlaybackEvent::SegmentSent {
        video: video(of),
        session: session(to),
        segment: 0,
        quality: Quality::new(720),
        node: NodeId::new(1),
    }
}

fn played(by: u32, of: u8, segment: u32) -> PlaybackEvent {
    PlaybackEvent::SegmentPlayed {
        video: video(of),
        session: session(by),
        segment,
    }
}

fn started(by: u32, of: u8) -> PlaybackEvent {
    PlaybackEvent::Started {
        video: video(of),
        session: session(by),
    }
}

fn stalled(by: u32, of: u8, millis: u32) -> PlaybackEvent {
    PlaybackEvent::Stall {
        video: video(of),
        session: session(by),
        segment: 1,
        millis,
    }
}

fn downloaded(of: u8) -> PlaybackEvent {
    PlaybackEvent::Downloaded { video: video(of) }
}

fn tick(by: u8) -> PlaybackEvent {
    PlaybackEvent::Tick {
        partition: FIRST,
        analytics: analytics(by),
    }
}

/// The totals of a video, and how often each segment was played.
type Stats = (Totals, BTreeMap<u32, u64>);

/// All sums that a node has handed over so far, as its file would have them.
#[derive(Default)]
struct Sums {
    totals: BTreeMap<VideoId, Totals>,
    plays: BTreeMap<(VideoId, u32), u64>,
}

impl Sums {
    fn of(&mut self, counts: &mut Counts, video: VideoId) -> Stats {
        let changes = counts.take_changes();
        for (video, more) in changes.totals {
            self.totals.entry(video).or_default().add(more);
        }
        for (segment, more) in changes.plays {
            *self.plays.entry(segment).or_default() += more;
        }
        let totals = self.totals.get(&video).copied().unwrap_or_default();
        let plays = self.plays.range((video, 0)..=(video, u32::MAX));
        let plays = plays.map(|((_, segment), count)| (*segment, *count));
        (totals, plays.collect())
    }
}

/// A node that reads one partition as fast as events arrive there.
struct Node {
    counts: Counts,
    sums: Sums,
    now: Timestamp,
}

impl Node {
    fn new(thresholds: Thresholds) -> Self {
        let mut counts = Counts::new(thresholds, [FIRST]);
        counts.id(|| analytics(1));
        Self {
            counts,
            sums: Sums::default(),
            now: start(),
        }
    }

    fn read(&mut self, event: PlaybackEvent) {
        let record = Record {
            offset: self.counts.next(FIRST),
            time: self.now,
            event: event.to_bytes().unwrap(),
        };
        self.counts.apply(FIRST, &record);
    }

    /// So many viewers get a segment in each window.
    fn watch(&mut self, viewers: u32, time: Duration) {
        let events: Vec<_> = (0..viewers).map(|viewer| sent(viewer, 0)).collect();
        self.read_in_each_window(&events, time);
    }

    /// The node also writes its ticks.
    fn read_in_each_window(&mut self, events: &[PlaybackEvent], time: Duration) {
        let end = self.now.saturating_add(time);
        while self.now < end {
            self.read(tick(1));
            for event in events {
                self.read(*event);
            }
            self.now = self.now.saturating_add(WINDOW);
        }
        self.read(tick(1));
    }

    fn decisions(&self, hot: &[u8]) -> Vec<(VideoId, Heat)> {
        let hot = hot.iter().copied().map(video).collect();
        let decisions = self.counts.decisions(&hot, self.now).into_iter();
        decisions.map(|made| (made.video, made.heat)).collect()
    }

    fn stats(&mut self, of: VideoId) -> Stats {
        self.sums.of(&mut self.counts, of)
    }

    fn plays(&mut self, of: VideoId) -> BTreeMap<u32, u64> {
        self.stats(of).1
    }

    fn viewers(&self, of: u8) -> u64 {
        let viewers = self.counts.viewers();
        viewers.get(&video(of)).copied().unwrap_or_default()
    }
}

#[test]
fn fifty_viewers_over_two_minutes_make_a_video_hot() {
    let mut node = Node::new(Thresholds::default());
    node.watch(50, SECOND * 110);
    assert_eq!((node.viewers(0), node.decisions(&[])), (45, vec![]));
    node.watch(50, SECOND * 10);
    assert_eq!(node.viewers(0), 50);
    assert_eq!(node.decisions(&[]), [(video(0), Heat::Hot)]);
    assert_eq!(node.decisions(&[0]), []);

    let mut node = Node::new(Thresholds::default());
    node.watch(49, MINUTE * 30);
    assert_eq!((node.viewers(0), node.decisions(&[])), (49, vec![]));
}

#[test]
fn the_most_popular_video_comes_first() {
    let mut node = Node::new(LOW);
    for _ in 0..4 {
        node.read(tick(1));
        for (of, viewers) in [(0, 4), (1, 6), (2, 5)] {
            for viewer in 0..viewers {
                node.read(sent(viewer, of));
            }
        }
        node.now = node.now.saturating_add(WINDOW);
    }
    node.read(tick(1));
    let hot = [1, 2, 0].map(|of| (video(of), Heat::Hot));
    assert_eq!(node.decisions(&[]), hot);
}

#[test]
fn a_video_cools_after_15_quiet_minutes_in_a_row() {
    let cool = [(video(0), Heat::Cool)];
    let mut node = Node::new(Thresholds::default());
    node.watch(15, MINUTE * 30);
    assert_eq!(node.decisions(&[0]), []);
    node.watch(14, SECOND * 890);
    assert_eq!(node.decisions(&[0]), []);
    node.watch(14, SECOND * 10);
    assert_eq!(node.decisions(&[0]), cool);
    node.watch(27, MINUTE);
    node.watch(14, MINUTE * 14);
    assert_eq!(node.decisions(&[0]), []);
    node.watch(14, MINUTE * 3);
    assert_eq!(node.decisions(&[0]), cool);
}

#[test]
fn a_hot_video_without_any_events_cools_too() {
    let mut node = Node::new(Thresholds::default());
    node.watch(0, SECOND * 890);
    assert_eq!(node.decisions(&[2]), []);
    node.watch(0, SECOND * 10);
    assert_eq!(node.decisions(&[2]), [(video(2), Heat::Cool)]);
}

#[test]
fn the_time_without_the_log_cools_nothing() {
    let mut node = Node::new(Thresholds::default());
    node.watch(50, MINUTE * 5);
    node.watch(0, MINUTE * 10);
    node.now = node.now.saturating_add(MINUTE * 30);
    node.watch(0, SECOND * 890);
    assert_eq!(node.decisions(&[0]), []);
    node.watch(0, SECOND * 10);
    assert_eq!(node.decisions(&[0]), [(video(0), Heat::Cool)]);
}

#[test]
fn a_late_tick_is_no_absence_of_the_log() {
    let mut node = Node::new(LOW);
    node.watch(3, MINUTE);
    node.now = node.now.saturating_add(SECOND * 40);
    node.read(tick(1));
    let quiet = [(video(0), Heat::Cool)];
    assert_eq!((node.viewers(0), node.decisions(&[0])), (0, vec![]));
    node.watch(0, SECOND * 10);
    assert_eq!(node.decisions(&[0]), quiet);
}

/// Seven days, as after the loss of the node's disk.
#[test]
fn old_bursts_turn_nothing_hot() {
    let mut node = Node::new(Thresholds::default());
    let today = node.now.saturating_add(DAY * 7);
    while node.now < today {
        for viewer in 0..60 {
            node.read(sent(viewer, 0));
        }
        node.read(tick(9));
        let hot = node.viewers(0) >= 50;
        assert!(node.decisions(&[]).is_empty());
        let pause = if hot { MINUTE * 60 } else { WINDOW };
        node.now = node.now.saturating_add(pause);
    }
    for _ in 0..12 {
        node.read(tick(9));
        node.now = node.now.saturating_add(WINDOW);
    }
    node.watch(0, SECOND * 10);
    assert_eq!(node.decisions(&[]), []);
    node.watch(50, MINUTE * 2);
    assert_eq!(node.decisions(&[]), [(video(0), Heat::Hot)]);
}

#[test]
fn a_node_decides_nothing_before_it_has_caught_up_in_every_partition() {
    let other = Partition::new(1);
    let mut counts = Counts::new(LOW, [FIRST, other]);
    counts.id(|| analytics(1));
    let mut read = |partition, second: u32, event: PlaybackEvent| {
        let record = Record {
            offset: counts.next(partition),
            time: start().saturating_add(SECOND * second),
            event: event.to_bytes().unwrap(),
        };
        counts.apply(partition, &record);
        counts.decisions(&BTreeSet::new(), record.time)
    };
    for second in (0..60).step_by(5) {
        for viewer in 0..3 {
            assert_eq!(read(FIRST, second, sent(viewer, 0)), []);
        }
        assert_eq!(read(other, second, tick(9)), []);
    }
    assert_eq!(read(FIRST, 60, tick(1)), []);
    assert_eq!(read(other, 60, tick(9)), []);
    let hot = read(other, 61, tick(1));
    let window = TimeWindow::of(start().saturating_add(SECOND * 50));
    let expected = Decision {
        video: video(0),
        heat: Heat::Hot,
        window,
    };
    assert_eq!(hot, [expected]);
}

#[test]
fn a_video_with_viewers_in_only_one_partition_stays_hot() {
    let partitions = [FIRST, Partition::new(1)];
    let mut counts = Counts::new(LOW, partitions);
    counts.id(|| analytics(1));
    let mut now = start();
    for _ in 0..10 {
        for (partition, events) in partitions.into_iter().zip([0..0, 0..2]) {
            for event in events.map(|viewer| sent(viewer, 0)).chain([tick(1)]) {
                let offset = counts.next(partition);
                let event = event.to_bytes().unwrap();
                counts.apply(
                    partition,
                    &Record {
                        offset,
                        time: now,
                        event,
                    },
                );
            }
        }
        now = now.saturating_add(WINDOW);
    }
    let hot = [video(0), video(1)].into();
    let decisions = counts.decisions(&hot, now).into_iter();
    let decisions: Vec<_> = decisions.map(|made| (made.video, made.heat)).collect();
    assert_eq!(decisions, [(video(1), Heat::Cool)]);
}

/// The metadata ignores every decision with an earlier window than the last one.
#[test]
fn no_decision_has_a_window_that_the_nodes_own_clock_does_not_confirm() {
    let mut node = Node::new(LOW);
    node.watch(3, MINUTE);
    assert_eq!(node.decisions(&[]).len(), 1);
    let right = node.now;
    node.now = right.saturating_add(DAY);
    node.watch(3, MINUTE);
    let none = BTreeSet::new();
    assert_eq!(node.counts.decisions(&none, right), []);
    node.now = right;
    node.watch(3, SECOND * 20);
    assert_eq!(node.decisions(&[]), []);
    node.watch(3, SECOND * 10);
    let window = TimeWindow::of(right.saturating_add(SECOND * 20));
    let decisions = node.counts.decisions(&none, node.now);
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].window, window);
    let much_later = node.now.saturating_add(MINUTE * 2);
    assert_eq!(node.counts.decisions(&none, much_later), []);
}

#[test]
fn new_events_count_even_if_the_clock_goes_back_while_old_ones_repeat() {
    let mut node = Node::new(LOW);
    node.watch(3, MINUTE);
    node.read(played(0, 0, 7));
    let read = node.counts.next(FIRST).get();

    let mut offset = 0;
    let mut time = start();
    let mut again = |node: &mut Node, event: PlaybackEvent, pause: Duration| {
        time = time.saturating_add(pause);
        let record = Record {
            offset: Offset::new(offset),
            time,
            event: event.to_bytes().unwrap(),
        };
        offset += 1;
        node.counts.apply(FIRST, &record);
    };
    for _ in 0..read / 2 {
        again(&mut node, played(0, 0, 7), SECOND / 10);
    }
    assert_eq!(node.plays(video(0))[&7], 1);
    let id = node.counts.id(|| analytics(2));
    assert_eq!(id, analytics(2));
    again(&mut node, tick(1), SECOND / 10);
    again(&mut node, played(0, 0, 7), SECOND / 10);
    assert_eq!(node.plays(video(0))[&7], 1);
    again(&mut node, tick(2), SECOND / 10);
    again(&mut node, played(0, 0, 7), SECOND / 10);
    assert_eq!(node.plays(video(0))[&7], 2);
}

#[test]
fn a_viewer_who_misses_a_window_is_still_shown() {
    let mut node = Node::new(Thresholds::default());
    node.watch(1, MINUTE * 2);
    node.watch(0, SECOND * 10);
    node.watch(1, SECOND * 50);
    let shown = |node: &Node, of| node.counts.shown_viewers(video(of), node.now);
    assert_eq!(node.viewers(0), 0);
    assert_eq!((shown(&node, 0), shown(&node, 1)), (Some(1), Some(0)));
    node.now = node.now.saturating_add(MINUTE * 5);
    assert_eq!(shown(&node, 0), None);
}

#[test]
fn a_viewer_who_only_reports_plays_counts() {
    let mut node = Node::new(DEMO);
    let plays: Vec<_> = (0..5).map(|viewer| played(viewer, 0, 3)).collect();
    node.read_in_each_window(&plays, SECOND * 20);
    assert_eq!(node.viewers(0), 5);
    assert_eq!(node.decisions(&[]), [(video(0), Heat::Hot)]);
}

#[test]
fn a_viewer_who_loads_and_plays_counts_once() {
    let mut node = Node::new(DEMO);
    let events = [sent(1, 0), played(1, 0, 3), sent(1, 0), played(1, 0, 4)];
    node.read_in_each_window(&events, SECOND * 20);
    assert_eq!(node.viewers(0), 1);
}

#[test]
fn starts_stalls_seeks_and_downloads_alone_count_nobody() {
    let mut node = Node::new(DEMO);
    let (video, session) = (video(0), session(1));
    let seek = PlaybackEvent::Seek {
        video,
        session,
        from: 1,
        to: 3,
    };
    let events = [started(1, 0), stalled(1, 0, 5), seek, downloaded(0)];
    node.read_in_each_window(&events, SECOND * 20);
    assert_eq!(node.counts.shown_viewers(video, node.now), Some(0));
}

#[test]
fn views_stalls_and_downloads_add_up_for_each_video() {
    let mut node = Node::new(DEMO);
    for event in [
        started(1, 0),
        stalled(1, 0, 400),
        started(1, 0),
        started(2, 1),
        stalled(2, 0, u32::MAX),
        downloaded(1),
        downloaded(0),
        downloaded(1),
    ] {
        node.read(event);
    }
    let first = Totals {
        views: 2,
        stalls: 2,
        stalled_millis: u64::from(u32::MAX) + 400,
        downloads: 1,
    };
    let second = Totals {
        views: 1,
        downloads: 2,
        ..Totals::default()
    };
    for (of, expected) in [(0, first), (1, second), (2, Totals::default())] {
        assert_eq!(node.stats(video(of)), (expected, BTreeMap::new()));
    }
}

#[test]
fn an_unreadable_event_is_counted_and_skipped() {
    let mut node = Node::new(LOW);
    let unknown: Bytes = r#"{"version":1,"event":{"applause":{}}}"#.into();
    for event in [unknown, Bytes::new()] {
        let record = Record {
            offset: node.counts.next(FIRST),
            time: node.now,
            event,
        };
        node.counts.apply(FIRST, &record);
    }
    node.read(played(0, 0, 1));
    assert_eq!(node.counts.unreadable(), 2);
    assert_eq!(node.counts.next(FIRST), Offset::new(3));
    assert_eq!(node.plays(video(0))[&1], 1);
}

/// Knows every event since the start, and counts them all again for each question.
struct Model {
    thresholds: Thresholds,
    /// Each with the time that it counts for.
    events: Vec<(Timestamp, PlaybackEvent)>,
    /// The first event since the log was last away, or its clock was put right.
    since: usize,
}

impl Model {
    fn new(thresholds: Thresholds) -> Self {
        Self {
            thresholds,
            events: Vec::new(),
            since: 0,
        }
    }

    fn read(&mut self, time: Timestamp, event: PlaybackEvent) {
        let mut time = time;
        if let Some((last, _)) = self.events.last() {
            let missing = window(time).saturating_sub(window(*last) + 1);
            if missing > 3 || time.saturating_add(MINUTE) < *last {
                self.since = self.events.len();
            } else {
                time = time.max(*last);
            }
        }
        self.events.push((time, event));
    }

    fn open(&self) -> u64 {
        window(self.events.last().unwrap().0)
    }

    fn first(&self) -> u64 {
        window(self.events[self.since].0)
    }

    fn average(&self, of: VideoId, last: u64) -> u64 {
        let averaged = u64::from(self.thresholds.averaged);
        let sessions = |counted: u64| {
            let events = self.events[self.since..].iter();
            let sessions = events.filter_map(|(time, event)| match event {
                PlaybackEvent::SegmentSent { video, session, .. }
                | PlaybackEvent::SegmentPlayed { video, session, .. }
                    if *video == of && window(*time) == counted =>
                {
                    Some(*session)
                }
                _ => None,
            });
            sessions.collect::<BTreeSet<_>>().len() as u64
        };
        (last + 1 - averaged..=last).map(sessions).sum::<u64>() / averaged
    }

    fn viewers(&self) -> BTreeMap<VideoId, u64> {
        let average = |of| (video(of), self.average(video(of), self.open() - 1));
        (0..VIDEOS).map(average).collect()
    }

    fn stats(&self, of: VideoId) -> Stats {
        let (mut totals, mut plays) = (Totals::default(), BTreeMap::new());
        for (_, event) in &self.events {
            match event {
                PlaybackEvent::SegmentPlayed { video, segment, .. } if *video == of => {
                    *plays.entry(*segment).or_default() += 1;
                }
                PlaybackEvent::Started { video, .. } if *video == of => totals.views += 1,
                PlaybackEvent::Stall { video, millis, .. } if *video == of => {
                    totals.stalls += 1;
                    totals.stalled_millis += u64::from(*millis);
                }
                PlaybackEvent::Downloaded { video } if *video == of => totals.downloads += 1,
                _ => {}
            }
        }
        (totals, plays)
    }

    fn decisions(&self, hot: &BTreeSet<VideoId>) -> Vec<(VideoId, Heat)> {
        let mut decisions = Vec::new();
        if self.open() == self.first() {
            return decisions;
        }
        let mut popular: Vec<_> = self.viewers().into_iter().collect();
        popular.sort_by_key(|&(video, viewers)| (Reverse(viewers), video));
        for (video, viewers) in popular {
            if viewers >= u64::from(self.thresholds.hot) && !hot.contains(&video) {
                decisions.push((video, Heat::Hot));
            }
        }
        for video in hot {
            let closed = (self.first()..self.open()).rev();
            let quiet =
                closed.take_while(|w| self.average(*video, *w) < u64::from(self.thresholds.quiet));
            if quiet.count() >= self.thresholds.cool_after as usize {
                decisions.push((*video, Heat::Cool));
            }
        }
        decisions
    }
}

fn window(time: Timestamp) -> u64 {
    time.as_millis() / 10_000
}

fn any_event() -> impl Strategy<Value = PlaybackEvent> {
    prop_oneof![
        12 => (0..8_u32, 0..VIDEOS).prop_map(|(to, of)| sent(to, of)),
        6 => (0..8_u32, 0..VIDEOS, 0..4_u32)
            .prop_map(|(by, of, segment)| played(by, of, segment)),
        2 => Just(tick(1)),
        1 => (0..VIDEOS, 0..5_000_u32).prop_map(|(of, millis)| stalled(0, of, millis)),
        1 => (0..VIDEOS).prop_map(|of| started(0, of)),
        1 => (0..VIDEOS).prop_map(downloaded),
    ]
}

/// The milliseconds from one event to the next.
fn any_pause() -> impl Strategy<Value = i64> {
    prop_oneof![
        40 => 0..2_500_i64,
        4 => 2_500..70_000_i64,
        1 => -70_000..0_i64,
        1 => prop_oneof![Just(-60_000_i64), Just(-60_001), Just(-86_400_000), Just(86_400_000)],
    ]
}

fn later(time: Timestamp, millis: i64) -> Timestamp {
    Timestamp::from_millis(time.as_millis().checked_add_signed(millis).unwrap())
}

#[derive(Debug, Clone)]
enum Step {
    Append(u64, PlaybackEvent),
    /// A power cut takes the latest events.
    LoseLast(usize),
    LoseAll,
}

fn any_step() -> impl Strategy<Value = Step> {
    prop_oneof![
        10 => any_event().prop_map(|event| Step::Append(0, event)),
        30 => (0..5_000_u64, any_event()).prop_map(|(pause, event)| Step::Append(pause, event)),
        1 => (1..30_usize).prop_map(Step::LoseLast),
        1 => Just(Step::LoseAll),
    ]
}

proptest! {
    #[test]
    fn the_counts_match_a_simple_model(
        thresholds in prop_oneof![Just(LOW), Just(DEMO)],
        events in prop::collection::vec((any_pause(), any_event()), 1..250),
        hot in prop::collection::btree_set((0..VIDEOS).prop_map(video), 0..=3),
    ) {
        let mut node = Node::new(thresholds);
        let mut model = Model::new(thresholds);
        node.read(tick(1));
        model.read(node.now, tick(1));
        for (pause, event) in events {
            node.now = later(node.now, pause);
            node.read(event);
            model.read(node.now, event);
            for (video, viewers) in model.viewers() {
                let counted = node.counts.viewers().get(&video).copied();
                prop_assert_eq!(counted.unwrap_or_default(), viewers);
                prop_assert_eq!(node.stats(video), model.stats(video));
            }
            let decisions = node.counts.decisions(&hot, node.now).into_iter();
            let decisions: Vec<_> = decisions.map(|made| {
                assert_eq!(made.window.get() + 1, model.open());
                (made.video, made.heat)
            }).collect();
            prop_assert_eq!(decisions, model.decisions(&hot));
        }
    }

    /// Whatever the log loses, a node that has read the rest of it again counts like one that read
    /// every event once.
    #[test]
    fn no_event_counts_twice_when_the_log_goes_back(
        steps in prop::collection::vec(any_step(), 1..300),
    ) {
        let mut log: Vec<Record> = Vec::new();
        let mut now = start();
        let mut counts = Counts::new(LOW, [FIRST]);
        let mut once = Node::new(LOW);
        let mut sums = Sums::default();
        let mut from = 0;
        for step in steps {
            match step {
                Step::Append(pause, event) => {
                    now = now.saturating_add(Duration::from_millis(pause));
                    let offset = Offset::new(log.len() as u64);
                    log.push(Record { offset, time: now, event: event.to_bytes().unwrap() });
                    once.now = now;
                    once.read(event);
                }
                // Kafka takes longer than this to start again.
                Step::LoseLast(count) => {
                    log.truncate(log.len().saturating_sub(count));
                    now = now.saturating_add(SECOND);
                }
                Step::LoseAll => {
                    log.clear();
                    now = now.saturating_add(SECOND);
                }
            }
            // The reader waits at its offset, so it notices at once when that is gone.
            if from > log.len() {
                from = 0;
            }
            for record in &log[from..] {
                counts.apply(FIRST, record);
            }
            from = log.len();
            prop_assert_eq!(counts.viewers(), once.counts.viewers());
            for of in 0..VIDEOS {
                let of = video(of);
                prop_assert_eq!(sums.of(&mut counts, of), once.stats(of));
            }
        }
        let back = counts.id(|| analytics(2));
        let tick = PlaybackEvent::Tick { partition: FIRST, analytics: back };
        let offset = counts.next(FIRST);
        counts.apply(FIRST, &Record { offset, time: now, event: tick.to_bytes().unwrap() });
        once.now = now;
        once.read(self::tick(1));
        let hot = (0..VIDEOS).map(video).collect();
        prop_assert_eq!(counts.decisions(&hot, now), once.counts.decisions(&hot, now));
    }

    #[test]
    fn no_time_or_offset_stops_the_node(
        records in prop::collection::vec((any::<u64>(), any::<u64>(), any_event()), 1..100),
        now in any::<u64>(),
    ) {
        let mut counts = Counts::new(LOW, [FIRST]);
        for (offset, time, event) in records {
            let time = Timestamp::from_millis(time);
            let event = event.to_bytes().unwrap();
            counts.apply(FIRST, &Record { offset: Offset::new(offset), time, event });
            counts.decisions(&BTreeSet::from([video(0)]), Timestamp::from_millis(now));
        }
    }
}

#[test]
fn thresholds_that_make_no_sense_are_refused() {
    let one = Thresholds {
        hot: 1,
        averaged: 1,
        quiet: 1,
        cool_after: 1,
    };
    for sensible in [one, LOW, DEMO, Thresholds::default()] {
        assert_eq!(sensible.check(), Ok(sensible));
    }
    let wrong = [
        (
            Thresholds {
                hot: 0,
                quiet: 0,
                ..one
            },
            InvalidThresholds::Zero,
        ),
        (Thresholds { averaged: 0, ..one }, InvalidThresholds::Zero),
        (
            Thresholds {
                cool_after: 0,
                ..one
            },
            InvalidThresholds::Zero,
        ),
        (
            Thresholds { quiet: 2, ..one },
            InvalidThresholds::QuietAboveHot,
        ),
    ];
    for (thresholds, reason) in wrong {
        assert_eq!(thresholds.check(), Err(reason));
    }
}
