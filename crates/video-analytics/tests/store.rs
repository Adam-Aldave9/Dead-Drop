//! Breaks the file with the counts at every disk call, while the log loses events too.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    path::Path,
    rc::Rc,
    time::Duration,
};

use redb::TableDefinition;
use video_analytics::{Counts, Decision, FileError, Store, Thresholds, Timeline, WINDOW};
use video_env::{
    Disk, File, database,
    sim::{Fault, SimDisk},
};
use video_types::{
    AnalyticsId, ClusterEvent, ClusterId, Event, EventNumber, Heat, LogPosition, Logged, NodeId,
    Offset, Partition, PlaybackEvent, Quality, Record, SessionId, Timestamp, Totals, VideoId,
};

const ROOT: &str = "/data";
const FILE: &str = "/data/analytics.redb";
const DAMAGED: &str = "/data/analytics.redb.damaged";
const BLOCK: u64 = 512;
const DEMO: Thresholds = Thresholds {
    hot: 5,
    averaged: 2,
    quiet: 2,
    cool_after: 6,
};
/// The node saves after so many events of a partition.
const SAVED_TOGETHER: usize = 7;
const PARTITIONS: [Partition; 2] = [Partition::new(0), Partition::new(1)];

fn video(id: u8) -> VideoId {
    VideoId::from_bytes([id; 16])
}

/// The video with this ID is in the partition with the same number.
fn sent(session: u8, of: u8) -> PlaybackEvent {
    PlaybackEvent::SegmentSent {
        video: video(of),
        session: SessionId::from_bytes([session; 16]),
        segment: 0,
        quality: Quality::new(720),
        node: NodeId::new(1),
    }
}

fn played(session: u8, of: u8, segment: u32) -> PlaybackEvent {
    PlaybackEvent::SegmentPlayed {
        video: video(of),
        session: SessionId::from_bytes([session; 16]),
        segment,
    }
}

fn started(session: u8, of: u8) -> PlaybackEvent {
    PlaybackEvent::Started {
        video: video(of),
        session: SessionId::from_bytes([session; 16]),
    }
}

fn stalled(session: u8, of: u8, millis: u32) -> PlaybackEvent {
    PlaybackEvent::Stall {
        video: video(of),
        session: SessionId::from_bytes([session; 16]),
        segment: 0,
        millis,
    }
}

fn tick(partition: Partition, by: u8) -> PlaybackEvent {
    PlaybackEvent::Tick {
        partition,
        analytics: AnalyticsId::from_bytes([by; 16]),
    }
}

/// Survives whatever happens to the node.
#[derive(Default)]
struct Log {
    now: Duration,
    playback: [Vec<Record>; 2],
    cluster: Vec<Record>,
    metadata_lost: u8,
    metadata_began: Duration,
}

/// What happens to the log before the node reads on.
#[derive(Debug, Clone, Copy)]
enum Stage {
    /// So many windows with viewers of both videos.
    Watch(u32, [u8; 2]),
    PowerCut {
        lost: usize,
    },
    NewDisk,
    /// Its positions start again, while the log keeps the events of the old one.
    NewMetadata,
    Away(Duration),
}

const STAGES: [Stage; 12] = [
    Stage::Watch(3, [6, 1]),
    Stage::PowerCut { lost: 4 },
    Stage::Watch(3, [6, 5]),
    Stage::PowerCut { lost: 9 },
    Stage::PowerCut { lost: 2 },
    Stage::Watch(8, [1, 7]),
    Stage::NewDisk,
    Stage::Watch(3, [5, 0]),
    Stage::NewMetadata,
    Stage::Away(Duration::from_secs(600)),
    Stage::Watch(7, [0, 5]),
    Stage::Watch(7, [5, 1]),
];

impl Log {
    fn time(&self) -> Timestamp {
        Timestamp::from_millis(1_800_000_000_000).saturating_add(self.now)
    }

    fn append(&mut self, partition: usize, event: PlaybackEvent) {
        let time = self.time();
        push(&mut self.playback[partition], time, &event);
    }

    fn enter(&mut self, stage: Stage) {
        self.now += Duration::from_secs(1);
        match stage {
            Stage::Watch(windows, viewers) => {
                for window in 0..windows {
                    for (partition, viewers) in viewers.into_iter().enumerate() {
                        let of = partition as u8;
                        self.append(partition, tick(PARTITIONS[partition], 1));
                        for session in 0..viewers {
                            self.append(partition, sent(session, of));
                        }
                        self.append(partition, played(0, of, window));
                        if window == 0 {
                            self.append(partition, started(0, of));
                        }
                        self.append(partition, stalled(0, of, 100 + window));
                    }
                    self.cluster_event();
                    self.now += WINDOW;
                }
            }
            Stage::PowerCut { lost } => {
                for log in self.playback.iter_mut().chain([&mut self.cluster]) {
                    log.truncate(log.len().saturating_sub(lost));
                }
            }
            Stage::NewDisk => {
                self.playback = Default::default();
                self.cluster.clear();
                // The metadata sends the events that it still has once more.
                self.cluster_event();
                for partition in 0..PARTITIONS.len() {
                    self.append(partition, played(0, partition as u8, 0));
                }
            }
            Stage::NewMetadata => {
                self.metadata_lost += 1;
                self.metadata_began = self.now;
                self.cluster_event();
            }
            Stage::Away(time) => self.now += time,
        }
    }

    fn cluster_event(&mut self) {
        let time = self.time();
        let age = self.now - self.metadata_began;
        let event = Logged {
            cluster: ClusterId::from_bytes([self.metadata_lost; 16]),
            number: EventNumber {
                position: LogPosition::new(age.as_secs() / 20),
                place: 0,
            },
            at: time,
            change: ClusterEvent::NodeDown {
                node: NodeId::new(1),
            },
        };
        push(&mut self.cluster, time, &event);
    }
}

fn push(log: &mut Vec<Record>, time: Timestamp, event: &impl Event) {
    log.push(Record {
        offset: Offset::new(log.len() as u64),
        time,
        event: event.to_bytes().unwrap(),
    });
}

/// As the log answers: from an offset that it does not have, it starts with its oldest event.
fn rest(log: &[Record], next: Offset) -> &[Record] {
    let next = next.get() as usize;
    log.get(next..).unwrap_or(log)
}

/// All that anyone can learn from the file once a stage is over.
#[derive(Debug, Clone, PartialEq)]
struct Known {
    counts: Counts,
    timeline: Timeline,
    stats: [(Totals, BTreeMap<u32, u64>); 2],
    decisions: [Vec<Decision>; 2],
}

/// One start of the node, until its disk breaks or all stages are over.
#[derive(Debug, Clone, Copy)]
struct Life {
    /// How many disk calls succeed before the fault.
    calls: u64,
    fault: Fault,
    end: End,
}

#[derive(Debug, Clone, Copy)]
enum End {
    /// The disk keeps what was not synced.
    Kill,
    PowerCut,
}

struct Node {
    disk: SimDisk,
    log: RefCell<Log>,
    /// The stage that the node is reading.
    stage: Cell<Option<usize>>,
    known: RefCell<Vec<Known>>,
    fault_reached: Cell<bool>,
}

impl Node {
    fn new() -> Self {
        Self {
            disk: SimDisk::new(),
            log: RefCell::default(),
            stage: Cell::default(),
            known: RefCell::default(),
            fault_reached: Cell::default(),
        }
    }

    fn create_root(&self) {
        self.disk.create_dir(Path::new(ROOT)).unwrap();
        self.disk.sync_dir(Path::new("/")).unwrap();
    }

    fn open(&self) -> Result<(Store, Counts, Timeline), FileError> {
        let (store, mut saved) = Store::open(&self.disk, Path::new(ROOT))?;
        Ok((store, saved.counts(DEMO, PARTITIONS), saved.timeline))
    }

    fn live(&self, life: Life) {
        self.disk.break_after(life.calls, life.fault);
        let ended = self.run();
        let reached = self.disk.repair();
        assert!(ended.is_ok() || reached, "{ended:?}");
        self.fault_reached.set(reached);
    }

    /// Goes through the stages that are left, and gives up at the first error.
    fn run(&self) -> Result<(), FileError> {
        let (store, mut counts, mut timeline) = self.open()?;
        if self.stage.get().is_some() {
            self.read(&store, &mut counts, &mut timeline)?;
        }
        while self.known.borrow().len() < STAGES.len() {
            let stage = self.known.borrow().len();
            self.stage.set(Some(stage));
            self.log.borrow_mut().enter(STAGES[stage]);
            self.read(&store, &mut counts, &mut timeline)?;
        }
        Ok(())
    }

    /// Reads all that is left of a stage, and then what the file knows.
    fn read(
        &self,
        store: &Store,
        counts: &mut Counts,
        timeline: &mut Timeline,
    ) -> Result<(), FileError> {
        let log = self.log.borrow();
        for (partition, records) in PARTITIONS.into_iter().zip(&log.playback) {
            for records in rest(records, counts.next(partition)).chunks(SAVED_TOGETHER) {
                for record in records {
                    counts.apply(partition, record);
                }
                store.save(&counts.take_changes(), None)?;
            }
        }
        for records in rest(&log.cluster, timeline.next()).chunks(2) {
            for record in records {
                timeline.apply(record);
            }
            store.save(&counts.take_changes(), timeline.take_changes().as_ref())?;
        }
        let known = self.ask(store, log.time())?;
        assert_eq!((&known.counts, &known.timeline), (&*counts, &*timeline));
        let stage = self.stage.take().unwrap();
        assert_eq!(self.known.borrow().len(), stage);
        self.known.borrow_mut().push(known);
        Ok(())
    }

    fn ask(&self, store: &Store, now: Timestamp) -> Result<Known, FileError> {
        let mut saved = store.read()?;
        let (counts, timeline) = (saved.counts(DEMO, PARTITIONS), saved.timeline);
        let mut asked = counts.clone();
        asked.id(|| AnalyticsId::from_bytes([9; 16]));
        for partition in PARTITIONS {
            let record = Record {
                offset: asked.next(partition),
                time: now,
                event: tick(partition, 9).to_bytes().unwrap(),
            };
            asked.apply(partition, &record);
        }
        let hot = BTreeSet::from([video(0), video(1)]);
        Ok(Known {
            counts,
            timeline,
            stats: [store.stats(video(0))?, store.stats(video(1))?],
            decisions: [&BTreeSet::new(), &hot].map(|hot| asked.decisions(hot, now)),
        })
    }
}

/// Goes through every life and then through the stages that are left. Returns what the node knew
/// after each stage, and whether the last life reached its fault.
fn after(lives: &[Life]) -> (Vec<Known>, bool) {
    let mut builder = video_sim::builder(1);
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();

    let node = Rc::new(Node::new());
    let starts = Cell::new(0);
    let (host, script) = (Rc::clone(&node), lives.to_vec());
    sim.host("node", move || {
        let start = starts.replace(starts.get() + 1);
        let (node, life) = (Rc::clone(&host), script.get(start).copied());
        async move {
            if start == 0 {
                node.create_root();
            }
            match life {
                Some(life) => node.live(life),
                None => {
                    node.run()?;
                    assert!(node.disk.open(Path::new(DAMAGED)).is_err());
                }
            }
            Ok(())
        }
    });
    for life in lives {
        sim.step().unwrap();
        match life.end {
            End::Kill => {}
            End::PowerCut => sim.crash("node"),
        }
        sim.bounce("node");
    }
    sim.step().unwrap();
    let known = node.known.take();
    assert_eq!(known.len(), STAGES.len(), "{lives:?}");
    (known, node.fault_reached.get())
}

/// Moves the fault later each time, until a run ends without reaching it.
fn breaks(first: u64, step: usize, lives: impl Fn(u64) -> Vec<Life>) -> usize {
    let (expected, _) = after(&[]);
    let broken = (first..).step_by(step).take_while(|&calls| {
        let lives = lives(calls);
        let (known, reached) = after(&lives);
        for (stage, (known, expected)) in known.iter().zip(&expected).enumerate() {
            assert_eq!(known, expected, "after stage {stage}: {lives:?}");
        }
        reached
    });
    broken.count()
}

#[test]
fn the_stages_have_what_the_crashes_should_meet() {
    let (known, _) = after(&[]);
    let decided = |heat, of| {
        let decision = |decision: &Decision| decision.heat == heat && decision.video == video(of);
        let decisions = known.iter().map(|known| known.decisions.iter().flatten());
        decisions.filter(|made| made.clone().any(decision)).count()
    };
    for of in [0, 1] {
        assert!(decided(Heat::Hot, of) > 0);
        assert!(decided(Heat::Cool, of) > 0);
    }
    // Each stage with viewers plays a segment in every window, and the new disk had one play.
    let plays = [7, 6, 6, 3, 3, 3, 3, 1];
    let plays: BTreeMap<_, _> = (0..).zip(plays).collect();
    let watched = [3, 3, 8, 3, 7, 7];
    let totals = Totals {
        views: watched.len() as u64,
        stalls: watched.iter().sum(),
        stalled_millis: watched.iter().flat_map(|&windows| 100..100 + windows).sum(),
    };
    let last = known.last().unwrap();
    assert_eq!(last.stats, [(totals, plays.clone()), (totals, plays)]);
    let numbers = last.timeline.events().map(|event| event.number);
    assert!(numbers.is_sorted_by(|a, b| a < b));
    assert!(last.timeline.events().count() > 5);
    let mut events = last.timeline.events();
    assert!(events.all(|event| event.cluster == ClusterId::from_bytes([1; 16])));
    let highest = |known: &Known| known.timeline.events().last().map(|event| event.number);
    let mut stages = known.windows(2);
    assert!(stages.any(|stages| highest(&stages[1]) < highest(&stages[0])));
}

fn breaks_once(fault: Fault, end: End) {
    let broken = breaks(0, 1, |calls| vec![Life { calls, fault, end }]);
    println!("{broken} disk calls");
    assert!(broken > 200);
}

fn breaks_twice(fault: Fault, end: End) {
    for first in [40, 150, 260, 370] {
        let life = |calls| Life { calls, fault, end };
        let broken = breaks(0, 7, |calls| vec![life(first), life(calls)]);
        assert!(broken > 10);
    }
}

#[test]
fn a_kill_at_any_disk_call_changes_nothing() {
    breaks_once(Fault::Stop, End::Kill);
}

#[test]
fn a_power_cut_at_any_disk_call_changes_nothing() {
    breaks_once(Fault::Stop, End::PowerCut);
}

#[test]
fn a_failure_of_any_disk_call_changes_nothing() {
    breaks_once(Fault::FailOnce, End::Kill);
}

#[test]
fn a_second_kill_while_the_node_recovers_changes_nothing() {
    breaks_twice(Fault::Stop, End::Kill);
}

#[test]
fn a_second_power_cut_while_the_node_recovers_changes_nothing() {
    breaks_twice(Fault::Stop, End::PowerCut);
}

#[test]
fn a_second_failure_while_the_node_recovers_changes_nothing() {
    breaks_twice(Fault::FailOnce, End::Kill);
}

/// The log still has all events, so the node can count them again.
fn starts_again_after(damages: impl Fn(&dyn File, u64) + 'static) {
    let mut sim = video_sim::builder(1).build();
    sim.client("node", async move {
        let node = Node::new();
        node.create_root();
        node.log.borrow_mut().enter(Stage::Watch(8, [6, 1]));
        let read = || {
            let (store, mut counts, mut timeline) = node.open().unwrap();
            node.stage.set(Some(0));
            node.read(&store, &mut counts, &mut timeline).unwrap();
            node.known.take().remove(0)
        };
        let expected = read();
        let mut set_aside = 0;
        for offset in (0..).step_by(BLOCK as usize) {
            let file = node.disk.open_or_create(Path::new(FILE)).unwrap();
            if offset >= file.size().unwrap() {
                break;
            }
            damages(&*file, offset);
            file.sync().unwrap();
            drop(file);
            assert_eq!(read(), expected, "damage at {offset}");
            let damaged = Path::new(DAMAGED);
            if node.disk.open(damaged).is_ok() {
                node.disk.remove_file(damaged).unwrap();
                set_aside += 1;
            }
        }
        println!("{set_aside} damaged files were set aside");
        assert!(set_aside > 5);
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn a_damaged_byte_costs_no_counts() {
    starts_again_after(|file, offset| {
        let mut byte = [0];
        file.read_at(offset, &mut byte).unwrap();
        file.write_at(offset, &[!byte[0]]).unwrap();
    });
}

#[test]
fn a_file_without_its_end_costs_no_counts() {
    starts_again_after(|file, offset| file.set_len(offset).unwrap());
}

/// Plays used to count nobody, and stalls still do.
fn by_the_old_rule(record: &Record) -> Record {
    let mut event = PlaybackEvent::from_bytes(&record.event).unwrap();
    if let PlaybackEvent::SegmentPlayed {
        video,
        session,
        segment,
    } = event
    {
        event = PlaybackEvent::Stall {
            video,
            session,
            segment,
            millis: 5,
        };
    }
    Record {
        event: event.to_bytes().unwrap(),
        ..record.clone()
    }
}

/// Four viewers are one too few to make a video hot, and two are just enough to keep it hot.
#[test]
fn counts_saved_by_the_old_rule_go_on_without_a_wrong_decision() {
    let mut log = Log::default();
    let ticks = |log: &mut Log| {
        for (partition, of) in PARTITIONS.into_iter().enumerate() {
            log.append(partition, tick(of, 1));
        }
    };
    for window in 0..10 {
        ticks(&mut log);
        for (partition, viewers) in [4, 2].into_iter().enumerate() {
            for session in 0..viewers {
                log.append(partition, sent(session, partition as u8));
                log.append(partition, played(session, partition as u8, window));
            }
        }
        log.now += WINDOW;
    }
    ticks(&mut log);
    let logs = PARTITIONS.into_iter().zip(log.playback);
    let records =
        logs.flat_map(|(partition, records)| records.into_iter().map(move |r| (partition, r)));
    let mut records: Vec<_> = records.collect();
    records.sort_by_key(|(_, record)| record.time);
    let hot = BTreeSet::from([video(1)]);

    let mut sim = video_sim::builder(1).build();
    sim.client("node", async move {
        let node = Node::new();
        node.create_root();
        for update in 0..records.len() - PARTITIONS.len() {
            let (old, new) = records.split_at(update);
            let (store, mut counts, _) = node.open()?;
            for (partition, record) in old {
                counts.apply(*partition, &by_the_old_rule(record));
            }
            store.save(&counts.take_changes(), None)?;
            drop(store);

            let (store, mut counts, _) = node.open()?;
            counts.id(|| AnalyticsId::from_bytes([1; 16]));
            for (partition, record) in new {
                counts.apply(*partition, record);
                let decisions = counts.decisions(&hot, record.time);
                assert_eq!(decisions, [], "updated after {update} events");
            }
            let now = records.last().unwrap().1.time;
            let shown = [0, 1].map(|of| counts.shown_viewers(video(of), now));
            assert_eq!(shown, [Some(4), Some(2)], "updated after {update} events");
            drop(store);
            node.disk.remove_file(Path::new(FILE))?;
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// Takes out what a file did not have before views were counted.
fn forget_the_totals(disk: &SimDisk) {
    let totals = TableDefinition::<&[u8; 16], &[u8]>::new("totals");
    let database = database::open(disk, Path::new(ROOT), "analytics.redb", |_| Ok(())).unwrap();
    let transaction = database.begin_write().unwrap();
    assert!(transaction.delete_table(totals).unwrap());
    transaction.commit().unwrap();
}

/// The update dies at every disk call in turn, and then starts again.
#[test]
fn a_file_from_before_views_were_counted_keeps_all_that_it_has() {
    let mut sim = video_sim::builder(1).build();
    sim.client("node", async {
        let mut log = Log::default();
        log.enter(Stage::Watch(3, [6, 1]));
        let mut broken = 0;
        Node::new().create_root();
        for (fault, calls) in [Fault::Stop, Fault::FailOnce]
            .into_iter()
            .flat_map(|fault| (0..60).map(move |calls| (fault, calls)))
        {
            let node = Node::new();
            let (store, mut counts, _) = node.open()?;
            for (partition, records) in PARTITIONS.into_iter().zip(&log.playback) {
                for record in records {
                    counts.apply(partition, record);
                }
            }
            store.save(&counts.take_changes(), None)?;
            let before = [store.stats(video(0))?, store.stats(video(1))?];
            assert!(
                before
                    .iter()
                    .all(|(totals, plays)| totals.views == 1 && plays.len() == 3)
            );
            drop(store);
            forget_the_totals(&node.disk);

            node.disk.break_after(calls, fault);
            let update = node.open();
            broken += u32::from(update.is_err());
            drop(update);
            node.disk.repair();

            let (store, mut after, _) = node.open()?;
            assert_eq!(after, counts);
            let (partition, event) = (PARTITIONS[0], started(1, 0).to_bytes()?);
            let record = Record {
                offset: after.next(partition),
                time: log.time(),
                event,
            };
            after.apply(partition, &record);
            store.save(&after.take_changes(), None)?;
            let one = Totals {
                views: 1,
                ..Totals::default()
            };
            assert_eq!(store.stats(video(0))?, (one, before[0].1.clone()));
            assert_eq!(
                store.stats(video(1))?,
                (Totals::default(), before[1].1.clone())
            );
            assert!(node.disk.open(Path::new(DAMAGED)).is_err());
            drop(store);
            node.disk.remove_file(Path::new(FILE))?;
        }
        println!("{broken} updates broke off");
        assert!(broken > 20);
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn old_cluster_events_leave_the_file() {
    let mut sim = video_sim::builder(1).build();
    sim.client("node", async {
        let node = Node::new();
        node.create_root();
        let (store, mut counts, mut timeline) = node.open()?;
        let mut log = Log::default();
        for _ in 0..1_500 {
            log.now += Duration::from_secs(20);
            log.cluster_event();
        }
        for records in log.cluster.chunks(400) {
            for record in records {
                timeline.apply(record);
            }
            store.save(&counts.take_changes(), timeline.take_changes().as_ref())?;
        }
        drop(store);
        let (_store, _, saved) = node.open()?;
        assert_eq!(saved, timeline);
        assert_eq!(saved.events().count(), 1_000);
        Ok(())
    });
    sim.run().unwrap();
}
