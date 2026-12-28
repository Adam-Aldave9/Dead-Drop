//! The event log of a run, which counts what gateways and leaders tell it.

use std::{
    ops::Add,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use video_env::{Env, sim::SimDisk};
use video_events::{Faults, MemoryLog};
use video_sim::runs::Run;
use video_types::{
    Event as _, EventLog, Offset, Partition, PlaybackEvent, Record, Reply, Target, Topic,
};

use crate::faults::{Event, Fault};

/// Without any delay, nobody could tell a gateway that waits for the log from one that does not.
const DELAY: Duration = Duration::from_millis(5);

pub struct RunLog {
    log: MemoryLog,
    is_away: AtomicBool,
    segments: Mutex<Sent>,
    changes: Mutex<Sent>,
}

/// How many events came while the log could be reached, and while it could not.
#[derive(Debug, Clone, Copy, Default)]
pub struct Sent {
    pub with_log: u32,
    pub without_log: u32,
}

impl Add for Sent {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            with_log: self.with_log + other.with_log,
            without_log: self.without_log + other.without_log,
        }
    }
}

impl Sent {
    pub fn are_all_above(self, limit: u32) -> bool {
        let Self {
            with_log,
            without_log,
        } = self;
        with_log > limit && without_log > limit
    }
}

impl RunLog {
    /// Nobody reaches it before it starts.
    pub fn new(seed: u64) -> Self {
        let env = Env::simulated(!seed.rotate_left(44), SimDisk::new());
        let faults = Faults {
            longest_delay: DELAY,
            ..Faults::default()
        };
        let log = MemoryLog::new(env, faults);
        log.stop();
        Self {
            log,
            is_away: AtomicBool::new(true),
            segments: Mutex::default(),
            changes: Mutex::default(),
        }
    }

    /// `None` if nothing is said about a log.
    pub fn of_run(run: &Run<Fault>) -> Option<Arc<Self>> {
        let mut events = run.faults.iter().map(|fault| &fault.event);
        let has_log = events.any(Event::is_about_the_log);
        has_log.then(|| Arc::new(Self::new(run.seed)))
    }

    pub fn start(&self) {
        self.is_away.store(false, Ordering::Relaxed);
        self.log.start();
    }

    pub fn stop(&self) {
        self.is_away.store(true, Ordering::Relaxed);
        self.log.stop();
    }

    pub fn is_away(&self) -> bool {
        self.is_away.load(Ordering::Relaxed)
    }

    /// The segments that gateways sent to viewers.
    pub fn segments(&self) -> Sent {
        *self.segments.lock().unwrap()
    }

    /// The changes that leaders wanted to publish, each try for itself.
    pub fn changes(&self) -> Sent {
        *self.changes.lock().unwrap()
    }

    fn count(&self, all: &Mutex<Sent>) {
        let mut sent = all.lock().unwrap();
        if self.is_away() {
            sent.without_log += 1;
        } else {
            sent.with_log += 1;
        }
    }
}

impl EventLog for RunLog {
    fn offer(&self, topic: Topic, to: Target, event: Bytes) {
        if topic == PlaybackEvent::TOPIC
            && let PlaybackEvent::SegmentSent { .. } = PlaybackEvent::from_bytes(&event).unwrap()
        {
            self.count(&self.segments);
        }
        self.log.offer(topic, to, event);
    }

    fn publish(&self, topic: Topic, to: Target, event: Bytes) -> Reply<'_, ()> {
        if topic != PlaybackEvent::TOPIC {
            self.count(&self.changes);
        }
        self.log.publish(topic, to, event)
    }

    fn partitions(&self, topic: Topic) -> Reply<'_, Vec<Partition>> {
        self.log.partitions(topic)
    }

    fn read(&self, topic: Topic, partition: Partition, from: Offset) -> Reply<'_, Vec<Record>> {
        self.log.read(topic, partition, from)
    }
}
