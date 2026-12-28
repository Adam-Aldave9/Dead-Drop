use std::{
    collections::BTreeMap,
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use tokio::time::Instant;
use video_env::Clock;
use video_types::{NodeId, Timestamp};

/// How far a leader's clock may be from another metadata node's. Two leaders can then be twice as
/// far apart. Garbage collection relies on that, so never change this without checking its limits.
const MAX_DISTANCE: Duration = Duration::from_secs(5 * 60 * 60);

/// The clocks of the other metadata nodes, as far as this node has heard while it leads.
#[derive(Default)]
pub(super) struct Clocks(Mutex<Readings>);

#[derive(Default)]
struct Readings {
    term: u64,
    others: BTreeMap<NodeId, Reading>,
}

/// A clock, compared with this node's timer, which nobody can set.
#[derive(Clone, Copy)]
struct Reading {
    time: Timestamp,
    at: Instant,
}

impl Reading {
    fn now(self, clock: &dyn Clock) -> Timestamp {
        let age = clock.instant().saturating_duration_since(self.at);
        self.time.saturating_add(age)
    }
}

fn agree(one: Timestamp, other: Timestamp) -> bool {
    one.abs_diff(other) <= MAX_DISTANCE
}

impl Clocks {
    /// `term` is the one in which this node leads. A new one starts without any readings, because
    /// somebody may have set the clocks since.
    pub(super) fn record(&self, term: u64, node: NodeId, time: Timestamp, clock: &dyn Clock) {
        let mut readings = self.readings();
        if term > readings.term {
            *readings = Readings {
                term,
                others: BTreeMap::new(),
            };
        }
        if term == readings.term {
            let at = clock.instant();
            readings.others.insert(node, Reading { time, at });
        }
    }

    /// This node's time, if another clock agrees with it.
    pub(super) fn confirmed(&self, term: u64, clock: &dyn Clock) -> Option<Timestamp> {
        let now = clock.now();
        let readings = self.readings();
        let mut others = readings.others.values();
        let confirmed = others.any(|other| agree(other.now(clock), now));
        (readings.term == term && confirmed).then_some(now)
    }

    /// Of two nodes that agree with each other, the one that this node heard from last.
    pub(super) fn successor(&self, term: u64, clock: &dyn Clock) -> Option<NodeId> {
        let readings = self.readings();
        if readings.term != term {
            return None;
        }
        let others = &readings.others;
        let agrees = others.iter().filter(|(node, reading)| {
            let mut rest = others.iter().filter(|(other, _)| other != node);
            rest.any(|(_, other)| agree(other.now(clock), reading.now(clock)))
        });
        let last = agrees.max_by_key(|(_, reading)| reading.at);
        last.map(|(node, _)| *node)
    }

    fn readings(&self) -> MutexGuard<'_, Readings> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use video_types::GarbageLimits;

    use super::*;

    const HOUR: Duration = Duration::from_secs(60 * 60);
    const NOON: Timestamp = Timestamp::from_millis(12 * 60 * 60 * 1_000);

    /// The first field is the time of day, and the second is the timer.
    struct Fixed(Timestamp, Instant);

    impl Clock for Fixed {
        fn now(&self) -> Timestamp {
            self.0
        }

        fn instant(&self) -> Instant {
            self.1
        }
    }

    fn start() -> Fixed {
        Fixed(NOON, video_env::Env::real().clock.instant())
    }

    fn at(hour: u32) -> Timestamp {
        Timestamp::from_millis(0).saturating_add(HOUR * hour)
    }

    fn node(number: u64) -> NodeId {
        NodeId::new(number)
    }

    /// One leader may open an upload, and the next one commit it by another clock.
    #[test]
    fn garbage_collection_allows_for_clocks_that_disagree() {
        let limits = GarbageLimits::default();
        let left = limits.unused() - limits.upload() - limits.list();
        assert!(left > MAX_DISTANCE * 2, "{left:?}");
    }

    #[test]
    fn one_clock_within_five_hours_is_enough() {
        let clock = start();
        for (others, confirmed) in [
            (vec![], false),
            (vec![17], true),
            (vec![7], true),
            (vec![18], false),
            (vec![6], false),
            (vec![6, 18], false),
            (vec![0, 13], true),
        ] {
            let clocks = Clocks::default();
            for (number, hour) in (2..).zip(&others) {
                clocks.record(1, node(number), at(*hour), &clock);
            }
            let now = clocks.confirmed(1, &clock);
            assert_eq!(now, confirmed.then_some(NOON), "{others:?}");
        }
    }

    #[test]
    fn a_new_term_asks_again() {
        let clock = start();
        let clocks = Clocks::default();
        clocks.record(1, node(2), NOON, &clock);
        assert_eq!(clocks.confirmed(2, &clock), None);
        clocks.record(2, node(3), at(20), &clock);
        clocks.record(1, node(2), NOON, &clock);
        assert_eq!(clocks.confirmed(2, &clock), None);
        assert_eq!(clocks.successor(2, &clock), None);
    }

    #[test]
    fn a_clock_that_is_set_is_noticed_without_a_new_reading() {
        let clock = start();
        let clocks = Clocks::default();
        clocks.record(1, node(2), NOON, &clock);
        let later = |hour, passed| Fixed(at(hour), clock.1 + HOUR * passed);
        assert_eq!(clocks.confirmed(1, &later(22, 10)), Some(at(22)));
        assert_eq!(clocks.confirmed(1, &later(22, 1)), None);
        assert_eq!(clocks.confirmed(1, &later(12, 10)), None);
    }

    #[test]
    fn the_lead_goes_to_a_node_that_a_third_one_agrees_with() {
        let clock = start();
        let later = Fixed(NOON, clock.1 + Duration::from_secs(1));
        let clocks = Clocks::default();
        clocks.record(1, node(2), at(23), &clock);
        assert_eq!(clocks.successor(1, &clock), None);
        clocks.record(1, node(3), at(1), &later);
        assert_eq!(clocks.successor(1, &later), None);
        clocks.record(1, node(3), at(22), &later);
        assert_eq!(clocks.successor(1, &later), Some(node(3)));
        clocks.record(1, node(2), at(22), &Fixed(NOON, later.1 + HOUR / 60));
        assert_eq!(clocks.successor(1, &later), Some(node(2)));
    }
}
