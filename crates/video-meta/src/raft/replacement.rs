//! A metadata node that lost its disk comes back as another instance. The leader gives it the place
//! of the old one in the Raft group, and then on the cluster map.
//!
//! Each step follows from what the group and the map say at that moment. A new leader therefore
//! goes on where the last one stopped, even in the middle of a change of the members.

use std::{collections::BTreeSet, time::Duration};

use openraft::{
    Membership, async_runtime::WatchReceiver, impls::ChangeMembers, raft::Precondition,
};
use tracing::{info, warn};
use video_types::{InstanceId, NodeId};

use super::{
    LogId, Member, RaftMetadata, RaftMetadataError, check_in::describe, sightings::Presence,
};

const EVERY: Duration = Duration::from_millis(500);
/// For a majority to store a change of the members.
const ANSWER_TIME: Duration = Duration::from_secs(5);
/// As many entries as fit into one message. openraft would let a node vote that lacks 5,000.
const LARGEST_GAP: u64 = 32;

type Members = Membership<InstanceId, Member>;

#[derive(Debug, PartialEq, Eq)]
enum Step {
    /// It gets the log from then on, but has no vote.
    AddLearner(InstanceId, Member),
    /// The new instance gets the vote, and every other one with its number leaves the group.
    Replace {
        old: BTreeSet<InstanceId>,
        new: InstanceId,
    },
}

/// How far the leader is, as it sees it itself.
struct Progress {
    members: Members,
    /// The entry with these members. The leader may only change what it has seen.
    changed_at: Option<LogId>,
    /// The members that lack at most [`LARGEST_GAP`] entries.
    caught_up: BTreeSet<InstanceId>,
}

/// `None` if nothing is left to do, or if the leader has to wait. An instance only ever takes the
/// place of one that has been silent for 5 seconds, or two processes with the same number could
/// go on replacing each other.
fn next_step(
    node_id: NodeId,
    on_map: Option<InstanceId>,
    progress: &Progress,
    presence: &Presence,
) -> Option<Step> {
    let members = &progress.members;
    let new = rightful(node_id, on_map, members, presence)?;
    let others = instances(members, node_id).filter(|other| *other != new);
    let old: BTreeSet<_> = others.collect();
    if has_only(members, node_id, new) {
        return None;
    }
    let mut old_voters = old.iter().filter(|other| votes(members, **other));
    if !old_voters.all(|other| presence.is_silent(*other)) {
        return None;
    }
    if members.get_node(&new).is_none() {
        let member = presence.present.get(&new)?.clone();
        return Some(Step::AddLearner(new, member));
    }
    let has_vote = members
        .get_joint_config()
        .iter()
        .all(|voters| voters.contains(&new));
    (has_vote || progress.caught_up.contains(&new)).then_some(Step::Replace { old, new })
}

/// The instance that should have this number. The one on the map keeps it until it is silent.
fn rightful(
    node_id: NodeId,
    on_map: Option<InstanceId>,
    members: &Members,
    presence: &Presence,
) -> Option<InstanceId> {
    if let Some(known) = on_map
        && !presence.is_silent(known)
    {
        return presence.present.contains_key(&known).then_some(known);
    }
    let present = presence.present.iter();
    let candidates = present.filter(|(_, member)| member.node_id == node_id);
    // If there are several, the leader stays with the one that has got furthest.
    let furthest = candidates.max_by_key(|(instance, _)| {
        let is_member = members.get_node(instance).is_some();
        (votes(members, **instance), is_member)
    });
    furthest.map(|(instance, _)| *instance)
}

fn instances(members: &Members, node_id: NodeId) -> impl Iterator<Item = InstanceId> {
    let same = members
        .nodes()
        .filter(move |(_, member)| member.node_id == node_id);
    same.map(|(instance, _)| *instance)
}

fn votes(members: &Members, instance: InstanceId) -> bool {
    members.voter_ids().any(|voter| voter == instance)
}

/// Whether the group is not in the middle of a change, and only this instance has the number.
fn has_only(members: &Members, node_id: NodeId, instance: InstanceId) -> bool {
    let is_settled = members.get_joint_config().len() == 1;
    is_settled && votes(members, instance) && instances(members, node_id).eq([instance])
}

impl RaftMetadata {
    /// Gives the place of a metadata node that lost its disk to the instance that came back, while
    /// this node leads. It can be dropped at any time.
    pub async fn replace_lost_disks(&self) -> ! {
        let mut last_trouble = None;
        loop {
            self.env.clock.sleep(EVERY).await;
            let trouble = match self.leading_term() {
                Ok(term) => self.settle_members(term).await.err(),
                Err(_) => None,
            };
            let trouble = trouble.map(|error| describe(&error));
            if let Some(trouble) = &trouble
                && last_trouble.as_ref() != Some(trouble)
            {
                warn!(%trouble, "cannot change the members of the metadata group");
            }
            last_trouble = trouble;
        }
    }

    /// Takes at most one step for each metadata node.
    async fn settle_members(&self, term: u64) -> Result<(), RaftMetadataError> {
        for &node_id in self.nodes.keys() {
            let (Some(progress), Some(presence)) = (self.progress(), self.presence(term)) else {
                return Ok(());
            };
            let on_map = self.instance_on_map(node_id);
            match next_step(node_id, on_map, &progress, &presence) {
                None => {}
                Some(Step::AddLearner(new, member)) => {
                    let add = ChangeMembers::AddNodes([(new, member)].into());
                    self.change_members(add, progress.changed_at).await?;
                    info!(%node_id, instance = %new, "a node with an empty disk gets the log");
                }
                Some(Step::Replace { old, new }) => {
                    let replace = ChangeMembers::Batch(vec![
                        ChangeMembers::RemoveVoters(old.clone()),
                        ChangeMembers::AddVoterIds([new].into()),
                        ChangeMembers::RemoveNodes(old.clone()),
                    ]);
                    self.change_members(replace, progress.changed_at).await?;
                    info!(%node_id, instance = %new, ?old, "an instance has replaced another");
                }
            }
        }
        Ok(())
    }

    /// If the leader stops in the middle, the group can be left with both the old and the new
    /// voters. The next step then starts from there.
    async fn change_members(
        &self,
        change: ChangeMembers<InstanceId, Member>,
        last_membership_log_id: Option<LogId>,
    ) -> Result<(), RaftMetadataError> {
        let unchanged = Precondition::LastMembershipLogId {
            last_membership_log_id,
        };
        let changed = self.raft.change_membership_if(change, false, [unchanged]);
        self.env.timeout(ANSWER_TIME, changed).await??;
        Ok(())
    }

    /// Whether `new` may have the place of `old` on the map. For a metadata node, this is the last
    /// step, so that a new leader that still finds the old instance there runs all of them again.
    /// Any other node has no place in the group, so it only has to wait for the silence.
    pub(super) fn has_replaced(
        &self,
        term: u64,
        node_id: NodeId,
        old: InstanceId,
        new: InstanceId,
    ) -> bool {
        let is_silent = self
            .presence(term)
            .is_some_and(|presence| presence.is_silent(old));
        let has_vote = || {
            let progress = self.progress();
            progress.is_some_and(|progress| has_only(&progress.members, node_id, new))
        };
        is_silent && (!self.nodes.contains_key(&node_id) || has_vote())
    }

    fn presence(&self, term: u64) -> Option<Presence> {
        let mut presence = self.sightings.presence(term, &*self.env.clock)?;
        // The leader needs no check-in to know that it is there.
        let own = Member {
            node_id: self.node_id,
            address: self.nodes.get(&self.node_id)?.clone(),
        };
        presence.present.insert(self.instance_id, own);
        Some(presence)
    }

    fn instance_on_map(&self, node_id: NodeId) -> Option<InstanceId> {
        self.state.read(|state| {
            let node = state.cluster_map().nodes.get(&node_id);
            node.map(|node| node.instance_id)
        })
    }

    /// `None` while the last change of the members has not reached a majority.
    fn progress(&self) -> Option<Progress> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let members = &metrics.membership_config;
        if members.log_id() != metrics.committed_membership_config.log_id() {
            return None;
        }
        let last = metrics.last_log_index?;
        let replicated = metrics.replication.as_ref()?.iter();
        let caught_up = replicated.filter(|(_, stored)| {
            stored.is_some_and(|stored| last.saturating_sub(stored.index()) <= LARGEST_GAP)
        });
        Some(Progress {
            members: members.membership().clone(),
            changed_at: *members.log_id(),
            caught_up: caught_up.map(|(instance, _)| *instance).collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};

    use super::*;

    const LOST: NodeId = NodeId::new(3);
    /// The other two metadata nodes, which stay as they are.
    const OTHERS: [u64; 2] = [10, 20];
    /// Three disks that the third node can have, one after another.
    const DISKS: [u64; 3] = [30, 31, 32];

    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    struct Group {
        voters: Vec<BTreeSet<InstanceId>>,
        nodes: BTreeSet<InstanceId>,
        on_map: InstanceId,
    }

    fn ids<const N: usize>(numbers: [u64; N]) -> BTreeSet<InstanceId> {
        numbers.map(InstanceId::from).into()
    }

    fn member(instance: InstanceId) -> Member {
        let node_id = match OTHERS.map(InstanceId::from) {
            [one, _] if one == instance => NodeId::new(1),
            [_, two] if two == instance => NodeId::new(2),
            _ => LOST,
        };
        Member {
            node_id,
            address: format!("node-{node_id}:7000"),
        }
    }

    impl Group {
        fn new() -> Self {
            let nodes = ids([OTHERS[0], OTHERS[1], DISKS[0]]);
            Self {
                voters: vec![nodes.clone()],
                nodes,
                on_map: InstanceId::from(DISKS[0]),
            }
        }

        fn members(&self) -> Members {
            let nodes = self.nodes.iter().map(|id| (*id, member(*id)));
            Members::new(self.voters.clone(), nodes.collect::<BTreeMap<_, _>>()).unwrap()
        }

        fn next_step(&self, caught_up: BTreeSet<InstanceId>, seen: &Presence) -> Option<Step> {
            let progress = Progress {
                members: self.members(),
                changed_at: None,
                caught_up,
            };
            next_step(LOST, Some(self.on_map), &progress, seen)
        }

        /// What the group can be after a step. A leader may stop between the two entries of a
        /// change of the voters, which openraft then leaves as they are.
        fn after(&self, step: Step) -> Vec<Self> {
            let mut group = self.clone();
            let (old, new) = match step {
                Step::AddLearner(new, _) => {
                    assert!(group.nodes.insert(new));
                    return vec![group];
                }
                Step::Replace { old, new } => (old, new),
            };
            let mut goal: BTreeSet<_> = self.voters.last().unwrap() - &old;
            goal.insert(new);
            group.nodes = &group.nodes - &old;
            group.voters = vec![goal.clone()];
            if self.voters.contains(&goal) {
                return vec![group];
            }
            let mut halfway = self.clone();
            halfway.voters.push(goal);
            vec![halfway, group]
        }
    }

    fn presence(present: impl IntoIterator<Item = InstanceId>) -> Presence {
        let others = OTHERS.map(InstanceId::from);
        let present = present.into_iter().chain(others);
        Presence {
            present: present.map(|id| (id, member(id))).collect(),
            is_complete: true,
        }
    }

    /// Every group that can come about while the third node changes its disks in any order.
    fn every_group() -> BTreeSet<Group> {
        let mut seen = BTreeSet::from([Group::new()]);
        let mut next = VecDeque::from([Group::new()]);
        while let Some(group) = next.pop_front() {
            for chosen in 0..1 << DISKS.len() {
                let present = DISKS.iter().enumerate();
                let present = present.filter(|(disk, _)| chosen & (1 << disk) != 0);
                let seen_now = presence(present.map(|(_, disk)| InstanceId::from(*disk)));
                let mut after = Vec::new();
                for caught_up in [BTreeSet::new(), ids(DISKS)] {
                    if let Some(step) = group.next_step(caught_up, &seen_now) {
                        check(&group, &step, &seen_now);
                        after.extend(group.after(step));
                    }
                }
                for disk in DISKS.map(InstanceId::from) {
                    let may_take_over = seen_now.is_silent(group.on_map)
                        && seen_now.present.contains_key(&disk)
                        && has_only(&group.members(), LOST, disk);
                    if may_take_over {
                        let on_map = disk;
                        after.push(Group {
                            on_map,
                            ..group.clone()
                        });
                    }
                }
                let new = after.into_iter().filter(|group| seen.insert(group.clone()));
                next.extend(new.collect::<Vec<_>>());
            }
        }
        seen
    }

    fn check(group: &Group, step: &Step, presence: &Presence) {
        let new = match step {
            Step::AddLearner(new, _) => new,
            Step::Replace { old, new } => {
                assert!(!old.contains(new));
                assert!(old.iter().all(|old| member(*old).node_id == LOST));
                for old in old.iter().filter(|old| votes(&group.members(), **old)) {
                    assert!(presence.is_silent(*old), "{group:?}: {step:?}");
                }
                new
            }
        };
        assert!(presence.present.contains_key(new), "{group:?}: {step:?}");
        assert!(
            *new == group.on_map || presence.is_silent(group.on_map),
            "{group:?}: {step:?}"
        );
    }

    /// Whatever has happened before, one instance that stays gets the vote and then the map.
    #[test]
    fn any_disk_that_stays_gets_the_place_in_the_end() {
        let groups = every_group();
        assert!(groups.len() > 50, "{}", groups.len());
        for start in &groups {
            for disk in DISKS.map(InstanceId::from) {
                let mut group = start.clone();
                let alone = presence([disk]);
                let mut steps = 0;
                while let Some(step) = group.next_step(ids(DISKS), &alone) {
                    group = group.after(step).pop().unwrap();
                    steps += 1;
                    assert!(steps <= 2, "{start:?} does not settle");
                }
                assert!(has_only(&group.members(), LOST, disk), "{start:?}: {disk}");
                assert_eq!(group.voters[0].len(), 3);
            }
        }
    }

    #[test]
    fn nothing_happens_before_the_old_instance_is_silent() {
        let [old, new, _] = DISKS.map(InstanceId::from);
        let group = Group::new();
        assert_eq!(group.next_step(ids(DISKS), &presence([old, new])), None);
        let is_complete = false;
        let too_early = Presence {
            is_complete,
            ..presence([new])
        };
        assert_eq!(group.next_step(ids(DISKS), &too_early), None);
        assert_eq!(group.next_step(ids(DISKS), &presence([])), None);
        let step = group.next_step(ids([]), &presence([new]));
        assert_eq!(step, Some(Step::AddLearner(new, member(new))));
    }

    #[test]
    fn a_new_instance_gets_no_vote_before_it_has_caught_up() {
        let [old, new, _] = DISKS.map(InstanceId::from);
        let mut group = Group::new();
        group.nodes.insert(new);
        assert_eq!(group.next_step(ids(OTHERS), &presence([new])), None);
        let old = [old].into();
        let step = group.next_step(ids(DISKS), &presence([new]));
        assert_eq!(step, Some(Step::Replace { old, new }));
    }

    /// The last leader has died before it could change the map.
    #[test]
    fn two_instances_do_not_take_the_vote_from_each_other() {
        let [old, voter, late] = DISKS.map(InstanceId::from);
        let voters = ids([OTHERS[0], OTHERS[1], DISKS[1]]);
        let group = Group {
            voters: vec![voters.clone()],
            nodes: voters,
            on_map: old,
        };
        assert_eq!(group.next_step(ids(DISKS), &presence([voter, late])), None);
        // The old disk is back, but the node with the vote still runs.
        assert_eq!(group.next_step(ids(DISKS), &presence([old, voter])), None);
        let step = group.next_step(ids(DISKS), &presence([old]));
        assert_eq!(step, Some(Step::AddLearner(old, member(old))));
    }
}
