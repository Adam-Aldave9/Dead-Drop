use std::{collections::BTreeSet, time::Duration};

use serde::{Deserialize, Serialize};
use video_types::{GarbageLimits, Homes, NodeId};

use crate::{Answers, Decision, Knowledge, List, decide};

/// What a simulation can make a node do wrong, to show that it would notice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mistake {
    /// Sweeps a chunk that an upload has just used.
    SweepAnyAge,
    /// Sweeps with a list that can be from before a commit, however old it is.
    SweepWithOldList,
    /// Sweeps a chunk although an upload has used it since the node looked at its age.
    SweepAfterOneLook,
    /// Deletes the copy of a moved chunk without asking its homes.
    MoveWithoutAsking,
    /// Asks and deletes although an upload has just used the copy of a moved chunk.
    MoveAnyAge,
    /// Asks the homes too early, and deletes its copy once that has been unused for long enough.
    AskTooEarly,
    /// Deletes the copy of a moved chunk once every home has said yes, whatever happened since.
    SkipSecondLook,
    /// Leaves its file of ages in place, so that a later start reads ages that are wrong by then.
    KeepAges,
    /// Finds a damaged copy, but still counts it as stored.
    KeepDamaged,
    /// Never reads its chunks to look for damage.
    SkipDiskCheck,
    /// Deletes the extra copy of a chunk that is no longer hot without asking its homes.
    CoolWithoutAsking,
    /// Ranks the homes of a hot chunk in another order, so that its first one is none any more.
    RankByHeat,
}

impl Mistake {
    /// Those that a wrong decision about one chunk can stand for.
    pub const DECISIONS: [Self; 6] = [
        Self::SweepAnyAge,
        Self::SweepWithOldList,
        Self::MoveWithoutAsking,
        Self::MoveAnyAge,
        Self::AskTooEarly,
        Self::SkipSecondLook,
    ];

    pub const SWEEPS: [Self; 3] = [
        Self::SweepAnyAge,
        Self::SweepWithOldList,
        Self::SweepAfterOneLook,
    ];

    /// What the node does wrong with a chunk that should have so many homes. `ranked` are all nodes,
    /// best first.
    pub(crate) fn about(self, node: NodeId, homes: Homes, ranked: &mut [NodeId]) -> Self {
        let place = ranked.iter().position(|ranked| *ranked == node);
        let extra = Homes::Three.count()..Homes::Five.count();
        match (self, homes) {
            (Self::CoolWithoutAsking, Homes::Three)
                if place.is_some_and(|place| extra.contains(&place)) =>
            {
                Self::MoveWithoutAsking
            }
            (Self::RankByHeat, Homes::Five) => {
                ranked.rotate_left(1.min(ranked.len()));
                self
            }
            (mistake, Homes::Three | Homes::Five) => mistake,
        }
    }

    /// Like [`decide`](crate::decide()), but the node makes this mistake.
    pub fn decide(self, chunk: &Knowledge<'_>, limits: &GarbageLimits) -> Decision {
        let mut chunk = *chunk;
        let (Some(list), Some(unused_for)) = (chunk.list, chunk.unused_for) else {
            return decide(&chunk, limits);
        };
        let is_about_dead_chunks = match self {
            Self::SweepAnyAge | Self::SweepWithOldList | Self::SweepAfterOneLook => true,
            Self::MoveWithoutAsking
            | Self::MoveAnyAge
            | Self::AskTooEarly
            | Self::SkipSecondLook => false,
            // It is wrong about something else.
            Self::KeepAges
            | Self::KeepDamaged
            | Self::SkipDiskCheck
            | Self::CoolWithoutAsking
            | Self::RankByHeat => {
                return decide(&chunk, limits);
            }
        };
        if list.live == is_about_dead_chunks {
            return decide(&chunk, limits);
        }
        let looks_unused = Some(unused_for.saturating_add(limits.unused()));
        let everyone: BTreeSet<_> = chunk.homes.iter().copied().collect();
        match self {
            Self::SweepAnyAge | Self::MoveAnyAge => chunk.unused_for = looks_unused,
            Self::SweepWithOldList => {
                chunk.list = Some(List {
                    age: Duration::ZERO,
                    ..list
                });
            }
            // Each of its two decisions is right, but it does not make the second one.
            Self::SweepAfterOneLook
            | Self::KeepAges
            | Self::KeepDamaged
            | Self::SkipDiskCheck
            | Self::CoolWithoutAsking
            | Self::RankByHeat => {}
            Self::MoveWithoutAsking => {
                chunk.answers = Some(Answers {
                    epoch: chunk.epoch,
                    asked_ago: Duration::ZERO,
                    yes: &everyone,
                });
            }
            Self::AskTooEarly => match &mut chunk.answers {
                Some(answers) if answers.asked_ago <= unused_for => {
                    answers.asked_ago = Duration::ZERO;
                }
                Some(_) | None => chunk.unused_for = looks_unused,
            },
            Self::SkipSecondLook => {
                if let Some(answers) = &mut chunk.answers
                    && everyone.is_subset(answers.yes)
                {
                    answers.epoch = chunk.epoch;
                    answers.asked_ago = Duration::ZERO;
                    chunk.unused_for = looks_unused;
                }
            }
        }
        decide(&chunk, limits)
    }
}
