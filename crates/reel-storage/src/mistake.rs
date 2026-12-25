use std::{collections::BTreeSet, sync::Arc, time::Duration};

use reel_types::GarbageLimits;
use serde::{Deserialize, Serialize};

use crate::{Answers, Decision, Knowledge, Repair, decide};

/// What a simulation can make a node do wrong, to show that it would notice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mistake {
    /// Sweeps a chunk that an upload has just used.
    SweepAnyAge,
    /// Deletes the copy of a moved chunk without asking its homes.
    MoveWithoutAsking,
    /// Asks and deletes although an upload has just used the copy of a moved chunk.
    MoveAnyAge,
    /// Asks the homes too early, and deletes its copy once that has been unused for long enough.
    AskTooEarly,
    /// Deletes the copy of a moved chunk once every home has said yes, whatever happened since.
    SkipSecondLook,
}

impl Mistake {
    pub const ALL: [Self; 5] = [
        Self::SweepAnyAge,
        Self::MoveWithoutAsking,
        Self::MoveAnyAge,
        Self::AskTooEarly,
        Self::SkipSecondLook,
    ];

    /// Like [`decide`](crate::decide()), but the node makes this mistake.
    pub fn decide(self, chunk: &Knowledge<'_>, limits: &GarbageLimits) -> Decision {
        let mut chunk = *chunk;
        let (Some(list), Some(unused_for)) = (chunk.list, chunk.unused_for) else {
            return decide(&chunk, limits);
        };
        if list.live == (self == Self::SweepAnyAge) {
            return decide(&chunk, limits);
        }
        let looks_unused = Some(unused_for.saturating_add(limits.unused()));
        let everyone: BTreeSet<_> = chunk.homes.iter().copied().collect();
        match self {
            Self::SweepAnyAge | Self::MoveAnyAge => chunk.unused_for = looks_unused,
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

impl Repair {
    /// Like [`keep_repairing`](Self::keep_repairing), but the node makes this mistake.
    pub async fn keep_repairing_with(&self, mistake: Mistake) -> ! {
        let decide =
            move |chunk: &Knowledge<'_>, limits: &GarbageLimits| mistake.decide(chunk, limits);
        self.keep_repairing_by(Arc::new(decide)).await
    }
}
