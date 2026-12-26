use std::{collections::VecDeque, mem};

use reel_types::{ClusterEvent, Event, EventNumber, Logged, Offset, Record};

const MOST_EVENTS: usize = 1_000;

/// The latest events of the cluster.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Timeline {
    next: Offset,
    events: VecDeque<Logged<ClusterEvent>>,
    unreadable: u64,
    unsaved: Option<Vec<Logged<ClusterEvent>>>,
}

/// What has changed since the last save.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimelineChanges {
    pub(crate) next: Offset,
    pub(crate) added: Vec<Logged<ClusterEvent>>,
    /// All before this one are gone.
    pub(crate) oldest: Option<EventNumber>,
}

impl Timeline {
    pub(crate) fn restore(next: Offset, events: VecDeque<Logged<ClusterEvent>>) -> Self {
        Self {
            next,
            events,
            ..Self::default()
        }
    }

    pub fn take_changes(&mut self) -> Option<TimelineChanges> {
        Some(TimelineChanges {
            added: mem::take(&mut self.unsaved)?,
            next: self.next,
            oldest: self.events.front().map(|event| event.number),
        })
    }

    pub fn next(&self) -> Offset {
        self.next
    }

    pub fn apply(&mut self, record: &Record) {
        self.next = record.offset.next();
        let unsaved = self.unsaved.get_or_insert_default();
        let Ok(event) = Logged::<ClusterEvent>::from_bytes(&record.event) else {
            self.unreadable = self.unreadable.saturating_add(1);
            return;
        };
        let latest = self.events.back().map(|event| event.number);
        if latest.is_some_and(|latest| event.number <= latest) {
            return;
        }
        unsaved.push(event.clone());
        self.events.push_back(event);
        if self.events.len() > MOST_EVENTS {
            self.events.pop_front();
        }
    }

    /// The oldest comes first.
    pub fn events(&self) -> impl DoubleEndedIterator<Item = &Logged<ClusterEvent>> {
        self.events.iter()
    }

    /// Events that were skipped because this version does not know them.
    pub fn unreadable(&self) -> u64 {
        self.unreadable
    }
}
