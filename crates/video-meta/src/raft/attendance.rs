use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use tokio::time::Instant;
use video_env::Clock;
use video_types::{
    CheckIn, ClusterMap, Counters, HotList, Node, NodeId, NodeState, Timestamp, VideoId,
    api::{CheckInStatus, ClusterStatus, Health, NodeStatus},
};

/// By then, every healthy node has checked in with a new leader.
const TIME_TO_TURN_UP: Duration = Duration::from_secs(2);
/// 10 seconds, and one more because the last check-in can be that old.
const RECENT: Duration = Duration::from_secs(11);

/// How long a node or a worker may be silent. All metadata nodes need the same limits, because any
/// can lead.
#[derive(Debug, Clone, Copy)]
pub struct SilenceLimits {
    suspect_after: Duration,
    down_after: Duration,
    lease_over_after: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "a node can be suspected after {TIME_TO_TURN_UP:?} at the earliest, and marked Down only after \
     that"
)]
pub struct InvalidLimits;

impl SilenceLimits {
    /// After the first, gateways try the node last. After the second, it is marked Down and gets
    /// no more chunks.
    pub fn new(suspect_after: Duration, down_after: Duration) -> Result<Self, InvalidLimits> {
        if suspect_after < TIME_TO_TURN_UP || down_after <= suspect_after {
            return Err(InvalidLimits);
        }
        Ok(Self {
            suspect_after,
            down_after,
            ..Self::default()
        })
    }

    /// So that a simulation need not wait for the usual time.
    #[cfg(any(test, feature = "sim"))]
    #[must_use]
    pub fn with_leases_over_after(self, lease_over_after: Duration) -> Self {
        Self {
            lease_over_after,
            ..self
        }
    }

    pub(super) fn suspect_after(&self) -> Duration {
        self.suspect_after
    }

    /// After this, a worker loses its jobs.
    pub(super) fn lease_over_after(&self) -> Duration {
        self.lease_over_after
    }
}

impl Default for SilenceLimits {
    fn default() -> Self {
        Self {
            suspect_after: Duration::from_secs(5),
            down_after: Duration::from_secs(10 * 60),
            lease_over_after: Duration::from_secs(30),
        }
    }
}

/// What the other nodes have told this one, for as long as it leads.
pub(super) struct Attendance {
    limits: SilenceLimits,
    records: Mutex<Records>,
}

#[derive(Default)]
struct Records {
    leading: Option<Leading>,
    /// When another leader last answered this node. If that leader dies and this node takes over,
    /// nothing else tells how long it has been silent. It may be healthy, though: others can have
    /// led since then.
    last_leader: Option<(NodeId, Instant)>,
}

struct Leading {
    term: u64,
    /// Nobody is blamed for a silence before this.
    since: Instant,
    nodes: BTreeMap<NodeId, Record>,
}

struct Record {
    at: Instant,
    time: Timestamp,
    counters: Counters,
    /// The counter of reads at each recent check-in.
    reads: VecDeque<(Instant, u64)>,
}

impl Records {
    /// Starts afresh with each new term. Returns `None` if the term is over.
    fn leading(&mut self, term: u64, now: Instant) -> Option<&mut Leading> {
        if self.leading.as_ref().is_none_or(|last| last.term < term) {
            self.leading = Some(Leading {
                term,
                since: now,
                nodes: BTreeMap::new(),
            });
        }
        self.leading.as_mut().filter(|leading| leading.term == term)
    }
}

impl Record {
    fn status(&self, clock: &dyn Clock) -> CheckInStatus {
        let now = clock.instant();
        let age = now.saturating_duration_since(self.at);
        let mut reads = self.reads.iter();
        let before = reads.find(|(at, _)| now.saturating_duration_since(*at) <= RECENT);
        let Counters {
            chunks,
            bytes,
            reads,
            missing,
            missing_extra: _,
        } = self.counters;
        CheckInStatus {
            millis_ago: u64::try_from(age.as_millis()).unwrap_or(u64::MAX),
            chunks,
            bytes,
            recent_reads: before.map_or(0, |(_, before)| reads.saturating_sub(*before)),
            clock_ahead_millis: self.time.saturating_add(age).millis_after(clock.now()),
            missing,
        }
    }
}

impl Attendance {
    pub(super) fn new(limits: SilenceLimits) -> Self {
        Self {
            limits,
            records: Mutex::default(),
        }
    }

    /// `term` is the one in which this node leads.
    pub(super) fn record(&self, term: u64, check_in: &CheckIn, clock: &dyn Clock) {
        let now = clock.instant();
        let mut records = self.records();
        let Some(leading) = records.leading(term, now) else {
            return;
        };
        let counters = check_in.counters.clone();
        let last = leading.nodes.remove(&check_in.node_id);
        let mut reads = last.map(|last| last.reads).unwrap_or_default();
        let has_restarted = reads.back().is_some_and(|(_, last)| *last > counters.reads);
        reads.retain(|(at, _)| !has_restarted && now.saturating_duration_since(*at) <= RECENT);
        reads.push_back((now, counters.reads));
        let record = Record {
            at: now,
            time: check_in.time,
            counters,
            reads,
        };
        leading.nodes.insert(check_in.node_id, record);
    }

    pub(super) fn leader_answered(&self, leader: NodeId, clock: &dyn Clock) {
        self.records().last_leader = Some((leader, clock.instant()));
    }

    /// `leader` is this node, and `term` the one in which it leads.
    pub(super) fn status(
        &self,
        term: u64,
        leader: NodeId,
        map: &ClusterMap,
        clock: &dyn Clock,
    ) -> ClusterStatus {
        let now = clock.instant();
        let mut records = self.records();
        let last_leader = records.last_leader;
        let leading = records.leading(term, now);
        let since = leading.as_ref().map_or(now, |leading| leading.since);
        let is_new = now.saturating_duration_since(since) < TIME_TO_TURN_UP;
        let last_leader = last_leader.filter(|_| !is_new);
        let nodes = map.nodes.iter().map(|(&id, node)| {
            let leading = leading.as_deref();
            let record = leading.and_then(|leading| leading.nodes.get(&id));
            let last_heard = match (record, last_leader) {
                (Some(record), _) => record.at.max(since),
                (None, Some((last_leader, at))) if last_leader == id => at,
                (None, _) => since,
            };
            let silence = now.saturating_duration_since(last_heard);
            let is_silent = silence >= self.limits.suspect_after;
            let health = if node.state == NodeState::Down {
                Health::Down
            } else if id == leader {
                Health::Responding
            } else if is_silent {
                Health::NotResponding
            } else if record.is_some() {
                Health::Responding
            } else {
                Health::Unknown
            };
            NodeStatus {
                id,
                address: node.address.clone(),
                health,
                last_check_in: record.map(|record| record.status(clock)),
            }
        });
        ClusterStatus::new(map.epoch, Some(leader), nodes.collect())
    }

    /// How many extra copies of each hot video the nodes lack. `None` for a video while one of them
    /// has not looked yet.
    pub(super) fn missing_extra(
        &self,
        term: u64,
        map: &ClusterMap,
        hot: &HotList,
        clock: &dyn Clock,
    ) -> BTreeMap<VideoId, Option<u64>> {
        let mut records = self.records();
        let leading = records.leading(term, clock.instant());
        let leading = leading.as_deref();
        let missing = |video: &VideoId| {
            // Once a node is down, others have to hold its copies, and they count what they lack.
            let mut homes = map
                .nodes
                .iter()
                .filter(|(_, node)| node.state == NodeState::Up);
            homes.try_fold(0_u64, |total, (id, _)| {
                let record = leading?.nodes.get(id)?;
                let missing = record.counters.missing_extra.get(video)?;
                Some(total.saturating_add(*missing))
            })
        };
        let videos = hot.videos.iter();
        videos.map(|video| (*video, missing(video))).collect()
    }

    /// The nodes that gateways should try last. The arguments are those of [`status`](Self::status).
    pub(super) fn suspects(
        &self,
        term: u64,
        leader: NodeId,
        map: &ClusterMap,
        clock: &dyn Clock,
    ) -> BTreeSet<NodeId> {
        let nodes = self.status(term, leader, map, clock).nodes.into_iter();
        let silent = nodes.filter(|node| node.health == Health::NotResponding);
        silent.map(|node| node.id).collect()
    }

    /// A node that has to be marked Down. Unlike a suspect, it counts from when this node began to
    /// lead at the earliest, even if it was the last leader.
    pub(super) fn lost<'a>(
        &self,
        term: u64,
        leader: NodeId,
        map: &'a ClusterMap,
        clock: &dyn Clock,
    ) -> Option<(NodeId, &'a Node)> {
        let now = clock.instant();
        let mut records = self.records();
        let leading = records.leading(term, now)?;
        let is_lost = |id: NodeId, node: &Node| {
            let record = leading.nodes.get(&id);
            let last_heard = record.map_or(leading.since, |record| record.at.max(leading.since));
            let silence = now.saturating_duration_since(last_heard);
            id != leader && node.state == NodeState::Up && silence >= self.limits.down_after
        };
        let mut nodes = map.nodes.iter().map(|(id, node)| (*id, node));
        nodes.find(|(id, node)| is_lost(*id, node))
    }

    /// Gives every node a fresh period, because this one could not have heard them.
    pub(super) fn excuse_all(&self, clock: &dyn Clock) {
        if let Some(leading) = &mut self.records().leading {
            leading.since = clock.instant();
        }
    }

    fn records(&self) -> MutexGuard<'_, Records> {
        self.records.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What a node can say by itself if no leader answers.
pub(super) fn without_leader(map: &ClusterMap) -> ClusterStatus {
    let nodes = map.nodes.iter().map(|(id, node)| NodeStatus {
        id: *id,
        address: node.address.clone(),
        health: match node.state {
            NodeState::Up => Health::Unknown,
            NodeState::Down => Health::Down,
        },
        last_check_in: None,
    });
    ClusterStatus::new(map.epoch, None, nodes.collect())
}

#[cfg(test)]
mod tests {
    use video_types::{CommandSet, Epoch, FailureDomain, InstanceId, LogPosition, Missing, Node};

    use super::*;

    const LEADER: NodeId = NodeId::new(1);
    const OTHER: NodeId = NodeId::new(2);
    const THIRD: NodeId = NodeId::new(3);
    const MISSING: Missing = Missing { copies: 7, lost: 2 };

    /// Milliseconds since the start of the test.
    struct Fixed(Instant, u64);

    impl Fixed {
        fn start() -> Self {
            Self(video_env::Env::real().clock.instant(), 0)
        }

        fn at(&self, millis: u64) -> Self {
            Self(self.0, millis)
        }
    }

    impl Clock for Fixed {
        fn now(&self) -> Timestamp {
            Timestamp::from_millis(1_000_000 + self.1)
        }

        fn instant(&self) -> Instant {
            self.0 + Duration::from_millis(self.1)
        }
    }

    fn node(id: NodeId) -> Node {
        Node {
            instance_id: InstanceId::from(id.get()),
            address: format!("node-{id}:7000"),
            capacity: 1,
            failure_domain: FailureDomain::new("rack-1"),
            state: NodeState::Up,
            commands: CommandSet::NEWEST,
        }
    }

    fn check_in(node_id: NodeId, clock: &Fixed, reads: u64) -> CheckIn {
        CheckIn {
            node_id,
            node: node(node_id),
            epoch: Epoch::new(3),
            time: clock.now(),
            counters: Counters {
                chunks: 5,
                bytes: 50,
                reads,
                missing: Some(MISSING),
                missing_extra: BTreeMap::new(),
            },
        }
    }

    fn status(attendance: &Attendance, term: u64, clock: &Fixed) -> ClusterStatus {
        let map = ClusterMap {
            epoch: Epoch::new(3),
            nodes: [LEADER, OTHER, THIRD].map(|id| (id, node(id))).into(),
        };
        attendance.status(term, LEADER, &map, clock)
    }

    fn health(attendance: &Attendance, term: u64, clock: &Fixed) -> [Health; 3] {
        let nodes = status(attendance, term, clock).nodes;
        nodes
            .iter()
            .map(|node| node.health)
            .collect::<Vec<_>>()
            .try_into()
            .unwrap()
    }

    #[test]
    fn a_node_may_be_silent_for_just_under_5_seconds() {
        use Health::{NotResponding, Responding, Unknown};
        let clock = Fixed::start();
        let attendance = Attendance::new(SilenceLimits::default());
        attendance.record(1, &check_in(OTHER, &clock, 0), &clock);
        for (millis, expected) in [
            (0, [Responding, Responding, Unknown]),
            (4_999, [Responding, Responding, Unknown]),
            (5_000, [Responding, NotResponding, NotResponding]),
        ] {
            let clock = clock.at(millis);
            assert_eq!(health(&attendance, 1, &clock), expected, "{millis}");
        }
        let clock = clock.at(6_000);
        attendance.record(1, &check_in(THIRD, &clock, 0), &clock);
        let now = health(&attendance, 1, &clock);
        assert_eq!(now, [Responding, NotResponding, Responding]);
    }

    #[test]
    fn a_hot_video_is_complete_only_once_every_node_has_looked() {
        let clock = Fixed::start();
        let attendance = Attendance::new(SilenceLimits::default());
        let [seen, new, cooled] = [1, 2, 3].map(|byte| VideoId::from_bytes([byte; 16]));
        let hot = HotList {
            version: LogPosition::new(1),
            videos: [seen, new].into(),
        };
        let report = |node, missing: &[(VideoId, u64)]| {
            let mut check_in = check_in(node, &clock, 0);
            check_in.counters.missing_extra = missing.iter().copied().collect();
            attendance.record(1, &check_in, &clock);
        };
        let up = map_of([NodeState::Up; 3]);
        let missing = |map| {
            let missing = attendance.missing_extra(1, map, &hot, &clock);
            assert!(missing.keys().eq([&seen, &new]));
            [missing[&seen], missing[&new]]
        };
        report(LEADER, &[(seen, 5), (cooled, 100)]);
        report(OTHER, &[(seen, 7), (new, 1)]);
        assert_eq!(missing(&up), [None, None]);
        let one_down = map_of([NodeState::Up, NodeState::Up, NodeState::Down]);
        assert_eq!(missing(&one_down), [Some(12), None]);
        report(LEADER, &[(seen, 0), (new, 0)]);
        report(THIRD, &[(seen, 0), (new, u64::MAX)]);
        assert_eq!(missing(&up), [Some(7), Some(u64::MAX)]);
        assert_eq!(missing(&one_down), [Some(7), Some(1)]);
    }

    fn map_of(states: [NodeState; 3]) -> ClusterMap {
        let nodes = [LEADER, OTHER, THIRD].into_iter().zip(states);
        ClusterMap {
            epoch: Epoch::new(3),
            nodes: nodes
                .map(|(id, state)| {
                    let node = node(id);
                    (id, Node { state, ..node })
                })
                .collect(),
        }
    }

    fn lost(attendance: &Attendance, term: u64, map: &ClusterMap, clock: &Fixed) -> Option<NodeId> {
        let lost = attendance.lost(term, LEADER, map, clock);
        lost.map(|(id, _)| id)
    }

    #[test]
    fn a_node_is_lost_after_exactly_10_minutes() {
        let start = Fixed::start();
        let attendance = Attendance::new(SilenceLimits::default());
        let up = map_of([NodeState::Up; 3]);
        // Node 3 has never checked in, so it counts from here as well.
        attendance.record(1, &check_in(OTHER, &start, 0), &start);
        assert_eq!(lost(&attendance, 1, &up, &start.at(599_999)), None);
        assert_eq!(lost(&attendance, 1, &up, &start.at(600_000)), Some(OTHER));

        let one_down = map_of([NodeState::Up, NodeState::Down, NodeState::Up]);
        let next = lost(&attendance, 1, &one_down, &start.at(600_000));
        assert_eq!(next, Some(THIRD));
        let both_down = map_of([NodeState::Up, NodeState::Down, NodeState::Down]);
        assert_eq!(lost(&attendance, 1, &both_down, &start.at(900_000)), None);

        let clock = start.at(600_000);
        attendance.record(1, &check_in(OTHER, &clock, 0), &clock);
        assert_eq!(
            lost(&attendance, 1, &up, &start.at(1_199_999)),
            Some(THIRD),
            "node 2 has checked in"
        );
    }

    #[test]
    fn a_new_leader_gives_every_node_a_fresh_period() {
        let start = Fixed::start();
        let attendance = Attendance::new(SilenceLimits::default());
        let up = map_of([NodeState::Up; 3]);
        attendance.record(1, &check_in(OTHER, &start, 0), &start);
        // Even the last leader, although this node knows how long that has been silent.
        attendance.leader_answered(THIRD, &start);
        assert_eq!(lost(&attendance, 5, &up, &start.at(599_000)), None);
        assert_eq!(lost(&attendance, 5, &up, &start.at(1_198_999)), None);
        let end = start.at(1_199_000);
        assert_eq!(lost(&attendance, 5, &up, &end), Some(OTHER));
    }

    #[test]
    fn a_leader_that_stood_still_blames_nobody() {
        use Health::{NotResponding, Responding};
        let start = Fixed::start();
        let attendance = Attendance::new(SilenceLimits::default());
        let up = map_of([NodeState::Up; 3]);
        for id in [OTHER, THIRD] {
            attendance.record(1, &check_in(id, &start, 0), &start);
        }
        let back = start.at(3_600_000);
        attendance.excuse_all(&back);
        assert_eq!(lost(&attendance, 1, &up, &back), None);
        assert_eq!(health(&attendance, 1, &back), [Responding; 3]);
        let later = start.at(3_605_000);
        let silent = [Responding, NotResponding, NotResponding];
        assert_eq!(health(&attendance, 1, &later), silent);
        assert_eq!(lost(&attendance, 1, &up, &start.at(4_199_999)), None);
        let end = start.at(4_200_000);
        assert_eq!(lost(&attendance, 1, &up, &end), Some(OTHER));
    }

    #[test]
    fn suspects_are_the_silent_nodes_that_are_not_down() {
        let start = Fixed::start();
        let attendance = Attendance::new(SilenceLimits::default());
        attendance.record(1, &check_in(OTHER, &start, 0), &start);
        let suspects =
            |map: &ClusterMap, millis| attendance.suspects(1, LEADER, map, &start.at(millis));
        let up = map_of([NodeState::Up; 3]);
        assert_eq!(suspects(&up, 4_999), [].into());
        assert_eq!(suspects(&up, 5_000), [OTHER, THIRD].into());
        let down = map_of([NodeState::Up, NodeState::Up, NodeState::Down]);
        assert_eq!(suspects(&down, 5_000), [OTHER].into());
        let status = attendance.status(1, LEADER, &down, &start.at(5_000));
        assert_eq!(status.nodes[2].health, Health::Down);
        assert_eq!(without_leader(&down).nodes[2].health, Health::Down);
    }

    #[test]
    fn a_node_is_suspected_before_it_is_down() {
        let limits = |suspect, down| {
            let [suspect, down] = [suspect, down].map(Duration::from_millis);
            SilenceLimits::new(suspect, down)
        };
        assert!(limits(5_000, 20_000).is_ok());
        assert!(limits(2_000, 2_001).is_ok());
        assert_eq!(limits(1_999, 20_000).err(), Some(InvalidLimits));
        assert_eq!(limits(5_000, 5_000).err(), Some(InvalidLimits));
    }

    #[test]
    fn a_new_leader_knows_only_when_the_last_one_answered() {
        use Health::{NotResponding, Responding, Unknown};
        let clock = Fixed::start();
        let attendance = Attendance::new(SilenceLimits::default());
        attendance.record(1, &check_in(THIRD, &clock, 0), &clock);
        attendance.leader_answered(OTHER, &clock.at(60_000));
        for (millis, expected) in [
            (62_000, [Responding, Unknown, Unknown]),
            (65_000, [Responding, NotResponding, Unknown]),
            (67_000, [Responding, NotResponding, NotResponding]),
        ] {
            let clock = clock.at(millis);
            assert_eq!(health(&attendance, 3, &clock), expected, "{millis}");
        }
        let nodes = status(&attendance, 3, &clock.at(67_000)).nodes;
        assert!(nodes.iter().all(|node| node.last_check_in.is_none()));

        let clock = clock.at(68_000);
        attendance.record(1, &check_in(OTHER, &clock, 0), &clock);
        let late = health(&attendance, 3, &clock);
        assert_eq!(late, [Responding, NotResponding, NotResponding]);
    }

    #[test]
    fn a_new_leader_blames_nobody_for_2_seconds() {
        use Health::{NotResponding, Responding, Unknown};
        let clock = Fixed::start();
        let attendance = Attendance::new(SilenceLimits::default());
        attendance.leader_answered(OTHER, &clock);
        for (millis, expected) in [
            (60_000, [Responding, Unknown, Unknown]),
            (61_999, [Responding, Unknown, Unknown]),
            (62_000, [Responding, NotResponding, Unknown]),
        ] {
            let clock = clock.at(millis);
            assert_eq!(health(&attendance, 3, &clock), expected, "{millis}");
        }
    }

    #[test]
    fn only_the_reads_of_the_last_10_seconds_count() {
        let start = Fixed::start();
        let attendance = Attendance::new(SilenceLimits::default());
        // The leader is asked between two check-ins.
        let recent = |millis| {
            let status = status(&attendance, 1, &start.at(millis + 500));
            status.nodes[1].last_check_in.unwrap().recent_reads
        };
        // Two reads in every second.
        for second in 0..=20 {
            let clock = start.at(second * 1_000);
            attendance.record(1, &check_in(OTHER, &clock, 100 + second * 2), &clock);
            assert_eq!(recent(second * 1_000), second.min(10) * 2, "{second}");
        }
        assert_eq!(recent(26_000), 8);
        assert_eq!(recent(40_000), 0);

        let clock = start.at(21_000);
        attendance.record(1, &check_in(OTHER, &clock, 3), &clock);
        assert_eq!(recent(21_000), 0, "the node has restarted");
        let clock = start.at(22_000);
        attendance.record(1, &check_in(OTHER, &clock, 7), &clock);
        assert_eq!(recent(22_000), 4);
    }

    #[test]
    fn a_clock_is_compared_as_it_runs_on() {
        let start = Fixed::start();
        for ahead in [-90_000, 0, 90_000] {
            let attendance = Attendance::new(SilenceLimits::default());
            let mut check_in = check_in(OTHER, &start, 0);
            let time = check_in.time.as_millis().checked_add_signed(ahead);
            check_in.time = Timestamp::from_millis(time.unwrap());
            attendance.record(1, &check_in, &start);
            let last = status(&attendance, 1, &start.at(3_000)).nodes[1].last_check_in;
            let expected = CheckInStatus {
                millis_ago: 3_000,
                chunks: 5,
                bytes: 50,
                recent_reads: 0,
                clock_ahead_millis: ahead,
                missing: Some(MISSING),
            };
            assert_eq!(last, Some(expected));
        }
    }
}
