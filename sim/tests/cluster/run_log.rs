//! The event log of a run, which counts what the gateways tell it.

use std::{
    ops::Add,
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use reel_env::{Env, sim::SimDisk};
use reel_events::{Faults, MemoryLog};
use reel_types::{Event, EventLog, Offset, Partition, PlaybackEvent, Record, Reply, Target, Topic};

/// Without any delay, nobody could tell a gateway that waits for the log from one that does not.
const DELAY: Duration = Duration::from_millis(5);

pub struct RunLog {
    log: MemoryLog,
    is_away: AtomicBool,
    sent: Mutex<Sent>,
}

/// How many segments the gateways sent to viewers while they reached the log, and while they did
/// not.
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
            sent: Mutex::default(),
        }
    }

    pub fn start(&self) {
        self.is_away.store(false, Ordering::Relaxed);
        self.log.start();
    }

    pub fn stop(&self) {
        self.is_away.store(true, Ordering::Relaxed);
        self.log.stop();
    }

    pub fn sent(&self) -> Sent {
        *self.sent.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl EventLog for RunLog {
    fn offer(&self, topic: Topic, to: Target, event: Bytes) {
        if topic == PlaybackEvent::TOPIC
            && let PlaybackEvent::SegmentSent { .. } = PlaybackEvent::from_bytes(&event).unwrap()
        {
            let mut sent = self.sent.lock().unwrap_or_else(PoisonError::into_inner);
            if self.is_away.load(Ordering::Relaxed) {
                sent.without_log += 1;
            } else {
                sent.with_log += 1;
            }
        }
        self.log.offer(topic, to, event);
    }

    fn publish(&self, topic: Topic, to: Target, event: Bytes) -> Reply<'_, ()> {
        self.log.publish(topic, to, event)
    }

    fn partitions(&self, topic: Topic) -> Reply<'_, Vec<Partition>> {
        self.log.partitions(topic)
    }

    fn read(&self, topic: Topic, partition: Partition, from: Offset) -> Reply<'_, Vec<Record>> {
        self.log.read(topic, partition, from)
    }
}
