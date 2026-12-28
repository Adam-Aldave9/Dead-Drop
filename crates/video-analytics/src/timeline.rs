use std::{collections::VecDeque, mem};

use video_types::{ClusterEvent, Event, EventNumber, Logged, Offset, Record};

const MOST_EVENTS: usize = 1_000;

/// The latest events of the cluster.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Timeline {
    next: Offset,
    events: VecDeque<Logged<ClusterEvent>>,
    unreadable: u64,
    unsaved: Option<Unsaved>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Unsaved {
    starts_again: bool,
    added: Vec<Logged<ClusterEvent>>,
}

/// What has changed since the last save.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimelineChanges {
    pub(crate) next: Offset,
    /// All that was saved before is gone.
    pub(crate) starts_again: bool,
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
        let Unsaved {
            starts_again,
            added,
        } = mem::take(&mut self.unsaved)?;
        Some(TimelineChanges {
            next: self.next,
            starts_again,
            added,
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
        if let Some(latest) = self.events.back() {
            if latest.cluster != event.cluster {
                // Its nodes and videos are gone, and the numbers of the new one start again.
                self.events.clear();
                *unsaved = Unsaved {
                    starts_again: true,
                    added: Vec::new(),
                };
            } else if event.number <= latest.number {
                return;
            }
        }
        unsaved.added.push(event.clone());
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
