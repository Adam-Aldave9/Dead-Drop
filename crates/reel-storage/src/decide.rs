//! Decides what a node does with one chunk. It has no clock, disk or network, so a test can try
//! every order of events on it.

use std::{collections::BTreeSet, time::Duration};

use reel_types::{Epoch, NodeId};

/// A copy may move away only if at least this many homes have the chunk.
const COPIES: usize = 3;

/// An upload must commit within less than `unused` minus `list`. Otherwise a node could delete the
/// copies that the upload relies on, with a list from before the commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// How old a list may get before nothing is deleted with it any more.
    pub list: Duration,
    /// How long no upload may have used a copy before it can be deleted.
    pub unused: Duration,
}

pub(crate) const LIMITS: Limits = Limits {
    list: Duration::from_secs(60 * 60),
    unused: Duration::from_secs(24 * 60 * 60),
};

/// What a node knows about one chunk.
#[derive(Debug, Clone, Copy)]
pub struct Knowledge<'a> {
    pub node: NodeId,
    /// The epoch of the map that names these homes.
    pub epoch: Epoch,
    pub homes: &'a [NodeId],
    /// How long no upload has used the copy on this node. `None` if it has none.
    pub unused_for: Option<Duration>,
    /// `None` until the node has got its first list.
    pub list: Option<List>,
    /// `None` if the node is not asking the homes.
    pub answers: Option<Answers<'a>>,
}

/// What the node's list of live chunks says.
#[derive(Debug, Clone, Copy)]
pub struct List {
    /// The time since the node asked for it.
    pub age: Duration,
    /// Whether a video uses the chunk.
    pub live: bool,
}

/// What the homes have said so far.
#[derive(Debug, Clone, Copy)]
pub struct Answers<'a> {
    /// The epoch in which they were asked.
    pub epoch: Epoch,
    /// The time since the node began to ask.
    pub asked_ago: Duration,
    /// The homes that have the chunk.
    pub yes: &'a BTreeSet<NodeId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// Leave everything as it is for now.
    Keep,
    /// Get a copy from another node.
    Fetch,
    /// Ask every home whether it has the chunk, and forget all earlier answers.
    Ask,
    /// Only right while the chunk's lock is held, because the next upload may use the copy.
    Delete,
}

pub fn decide(chunk: &Knowledge<'_>, limits: &Limits) -> Decision {
    let Some(list) = chunk.list else {
        return Decision::Keep;
    };
    let is_home = chunk.homes.contains(&chunk.node);
    match chunk.unused_for {
        None if list.live && is_home => Decision::Fetch,
        None => Decision::Keep,
        Some(_) if list.live && is_home => Decision::Keep,
        Some(unused_for) if list.live => move_away(chunk, unused_for, limits),
        Some(unused_for) if list.age < limits.list && unused_for >= limits.unused => {
            Decision::Delete
        }
        Some(_) => Decision::Keep,
    }
}

fn move_away(chunk: &Knowledge<'_>, unused_for: Duration, limits: &Limits) -> Decision {
    if chunk.homes.len() < COPIES || unused_for < limits.unused {
        return Decision::Keep;
    }
    // A home that said yes before that may have swept its copy since, with a list from before the
    // commit. An upload that used the copy after the question makes the answers worthless too.
    let was_unused_when_asked =
        |answers: &Answers<'_>| unused_for.saturating_sub(answers.asked_ago) >= limits.unused;
    match chunk.answers {
        Some(answers) if answers.epoch == chunk.epoch && was_unused_when_asked(&answers) => {
            if chunk.homes.iter().all(|home| answers.yes.contains(home)) {
                Decision::Delete
            } else {
                Decision::Keep
            }
        }
        Some(_) | None => Decision::Ask,
    }
}
