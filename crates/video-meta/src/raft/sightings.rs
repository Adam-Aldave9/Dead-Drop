use std::{
    collections::BTreeMap,
    sync::{Mutex, PoisonError},
    time::Duration,
};

use tokio::time::Instant;
use video_env::Clock;
use video_types::{CheckIn, InstanceId};

use super::{Member, lost_nodes::LONGEST_PAUSE};

/// Nodes check in once a second.
const LONGEST_SILENCE: Duration = Duration::from_secs(5);

/// When each instance last checked in with this node, for as long as it leads. `Attendance` goes by
/// the numbers of the nodes, so it cannot tell two instances with the same number apart.
#[derive(Default)]
pub(super) struct Sightings(Mutex<Option<Leading>>);

struct Leading {
    term: u64,
    /// Nobody is blamed for a silence before this.
    since: Instant,
    /// The last time that anything was asked or recorded here.
    last_use: Instant,
    last: BTreeMap<InstanceId, (Member, Instant)>,
}

/// Who is there at one moment.
#[derive(Debug, Default)]
pub(super) struct Presence {
    pub(super) present: BTreeMap<InstanceId, Member>,
    /// This node has led for long enough, without a pause, to have heard from every instance that
    /// still runs.
    pub(super) is_complete: bool,
}

impl Presence {
    /// An instance that is neither present nor silent may not have had the time to check in.
    pub(super) fn is_silent(&self, instance: InstanceId) -> bool {
        self.is_complete && !self.present.contains_key(&instance)
    }
}

impl Sightings {
    /// `term` is the one in which this node leads.
    pub(super) fn record(&self, term: u64, check_in: &CheckIn, clock: &dyn Clock) {
        let member = Member {
            node_id: check_in.node_id,
            address: check_in.node.address.clone(),
        };
        self.leading(term, clock, |leading, now| {
            let seen = (member, now);
            leading.last.insert(check_in.node.instance_id, seen);
        });
    }

    /// `None` if the term is over.
    pub(super) fn presence(&self, term: u64, clock: &dyn Clock) -> Option<Presence> {
        self.leading(term, clock, |leading, now| {
            let last = leading.last.iter();
            Presence {
                present: last
                    .map(|(id, (member, _))| (*id, member.clone()))
                    .collect(),
                is_complete: is_long_ago(leading.since, now),
            }
        })
    }

    /// Starts afresh with each new term, and forgets who has been silent for too long.
    ///
    /// A leader uses this several times a second. After a longer pause it stood still itself, and
    /// this is where it finds out, before anything can be decided on the silence of the others.
    fn leading<T>(
        &self,
        term: u64,
        clock: &dyn Clock,
        work: impl FnOnce(&mut Leading, Instant) -> T,
    ) -> Option<T> {
        let now = clock.instant();
        let mut leading = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if leading.as_ref().is_none_or(|last| last.term < term) {
            *leading = Some(Leading {
                term,
                since: now,
                last_use: now,
                last: BTreeMap::new(),
            });
        }
        let leading = leading.as_mut().filter(|leading| leading.term == term)?;
        if now.saturating_duration_since(leading.last_use) > LONGEST_PAUSE {
            leading.since = now;
        }
        leading.last_use = now;
        leading.last.retain(|_, (_, at)| !is_long_ago(*at, now));
        Some(work(leading, now))
    }
}

fn is_long_ago(at: Instant, now: Instant) -> bool {
    now.saturating_duration_since(at) >= LONGEST_SILENCE
}

#[cfg(test)]
mod tests {
    use video_types::{
        CommandSet, Counters, Epoch, FailureDomain, Node, NodeId, NodeState, Timestamp,
    };

    use super::*;

    /// Milliseconds since the start of the test.
    struct Fixed(Instant, u64);

    impl Clock for Fixed {
        fn now(&self) -> Timestamp {
            Timestamp::from_millis(self.1)
        }

        fn instant(&self) -> Instant {
            self.0 + Duration::from_millis(self.1)
        }
    }

    fn check_in(number: u64, instance: InstanceId) -> CheckIn {
        CheckIn {
            node_id: NodeId::new(number),
            node: Node {
                instance_id: instance,
                address: format!("node-{number}:7000"),
                capacity: 1,
                failure_domain: FailureDomain::new("rack-1"),
                state: NodeState::Up,
                commands: CommandSet::NEWEST,
            },
            epoch: Epoch::default(),
            time: Timestamp::default(),
            counters: Counters::default(),
        }
    }

    #[test]
    fn two_instances_with_one_number_are_told_apart() {
        let start = video_env::Env::real().clock.instant();
        let at = |millis| Fixed(start, millis);
        let [old, new] = [30, 31].map(InstanceId::from);
        let sightings = Sightings::default();
        sightings.record(1, &check_in(3, old), &at(0));
        for millis in [1_000, 2_000, 3_000, 4_000, 4_999, 5_000] {
            let old_is_silent = millis == 5_000;
            sightings.record(1, &check_in(3, new), &at(millis));
            let presence = sightings.presence(1, &at(millis)).unwrap();
            assert_eq!(presence.is_silent(old), old_is_silent, "{millis}");
            assert!(!presence.is_silent(new));
            assert_eq!(presence.present[&new].node_id, NodeId::new(3));
        }
    }

    #[test]
    fn a_new_leader_calls_nobody_silent_for_5_seconds() {
        let start = video_env::Env::real().clock.instant();
        let at = |millis| Fixed(start, millis);
        let instance = InstanceId::from(30);
        let sightings = Sightings::default();
        sightings.record(1, &check_in(3, instance), &at(0));
        for (millis, is_silent) in [
            (60_000, false),
            (62_500, false),
            (64_999, false),
            (65_000, true),
        ] {
            let presence = sightings.presence(4, &at(millis)).unwrap();
            assert!(presence.present.is_empty());
            assert_eq!(presence.is_silent(instance), is_silent, "{millis}");
        }
        assert!(sightings.presence(1, &at(65_000)).is_none());
        sightings.record(1, &check_in(3, instance), &at(65_000));
        assert!(
            sightings
                .presence(4, &at(65_000))
                .unwrap()
                .is_silent(instance)
        );
    }

    /// Whoever checks in first after that is not the only one that still runs.
    #[test]
    fn a_leader_that_stood_still_calls_nobody_silent_for_5_seconds() {
        let start = video_env::Env::real().clock.instant();
        let at = |millis| Fixed(start, millis);
        let [old, new] = [30, 31].map(InstanceId::from);
        for pause in [3_001, 5_000, 60_000] {
            let sightings = Sightings::default();
            for millis in (0..=10_000).step_by(1_000) {
                sightings.record(1, &check_in(3, old), &at(millis));
            }
            let back = 10_000 + pause;
            for (millis, is_silent) in [
                (back, false),
                (back + 2_500, false),
                (back + 4_999, false),
                (back + 5_000, true),
            ] {
                sightings.record(1, &check_in(3, new), &at(millis));
                let presence = sightings.presence(1, &at(millis)).unwrap();
                assert_eq!(presence.is_silent(old), is_silent, "{pause} {millis}");
            }
        }
    }
}
