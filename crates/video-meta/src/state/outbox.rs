use std::collections::VecDeque;

use serde::{Deserialize, Serialize};
use video_types::{
    ClusterEvent, ClusterId, EventNumber, LogPosition, Logged, Outcome, Timestamp, VideoEvent,
};

const MOST_EVENTS: usize = 10_000;

/// The events that may not have reached Kafka yet, oldest first. It keeps none before the leader
/// has marked for the first time, because a cluster without Kafka would never empty it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outbox {
    cluster: Option<ClusterId>,
    waiting: VecDeque<Waiting>,
    dropped: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Waiting {
    number: EventNumber,
    at: Timestamp,
    change: LogEvent,
}

/// An event of either topic that the metadata log fills.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogEvent {
    Video(VideoEvent),
    Cluster(ClusterEvent),
}

impl From<VideoEvent> for LogEvent {
    fn from(event: VideoEvent) -> Self {
        Self::Video(event)
    }
}

impl From<ClusterEvent> for LogEvent {
    fn from(event: ClusterEvent) -> Self {
        Self::Cluster(event)
    }
}

impl Outbox {
    /// `None` while it keeps no events.
    pub fn cluster(&self) -> Option<ClusterId> {
        self.cluster
    }

    pub fn events(&self) -> impl Iterator<Item = Logged<LogEvent>> {
        self.waiting.iter().filter_map(|event| self.named(event))
    }

    pub fn oldest(&self) -> Option<Logged<LogEvent>> {
        self.named(self.waiting.front()?)
    }

    /// The first event with a higher number than this.
    pub fn after(&self, number: EventNumber) -> Option<Logged<LogEvent>> {
        let next = self.waiting.partition_point(|event| event.number <= number);
        self.named(self.waiting.get(next)?)
    }

    pub fn waiting(&self) -> usize {
        self.waiting.len()
    }

    /// How many there was no room for.
    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    fn named(&self, event: &Waiting) -> Option<Logged<LogEvent>> {
        Some(Logged {
            cluster: self.cluster?,
            number: event.number,
            at: event.at,
            change: event.change,
        })
    }

    /// `at` is the position and the time of the entry.
    pub(super) fn add(&mut self, at: (LogPosition, Timestamp), change: impl Into<LogEvent>) {
        if self.cluster.is_none() {
            return;
        }
        let (position, at) = at;
        let last = self.waiting.back().map(|last| last.number);
        let place = match last.filter(|last| last.position == position) {
            Some(last) => last.place.saturating_add(1),
            None => 0,
        };
        self.waiting.push_back(Waiting {
            number: EventNumber { position, place },
            at,
            change: change.into(),
        });
        if self.waiting.len() > MOST_EVENTS {
            self.waiting.pop_front();
            self.dropped = self.dropped.saturating_add(1);
        }
    }

    /// The first mark gives the cluster its ID. One with another ID changes nothing.
    pub(super) fn mark(&mut self, cluster: ClusterId, through: EventNumber) -> Outcome {
        if *self.cluster.get_or_insert(cluster) == cluster {
            let published = self
                .waiting
                .partition_point(|event| event.number <= through);
            self.waiting.drain(..published);
        }
        Outcome::EventsMarked
    }
}
