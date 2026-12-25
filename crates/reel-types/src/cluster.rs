use std::{
    collections::{BTreeMap, BTreeSet},
    iter::Sum,
};

use serde::{Deserialize, Serialize};

use crate::{CommandSet, Epoch, InstanceId, LogPosition, NodeId, Timestamp};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMap {
    pub epoch: Epoch,
    pub nodes: BTreeMap<NodeId, Node>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    pub instance_id: InstanceId,
    /// The host and port of its gRPC server.
    pub address: String,
    /// The most bytes of chunks that it keeps.
    pub capacity: u64,
    pub failure_domain: FailureDomain,
    /// Logs and snapshots from before milestone 3 do not have it.
    #[serde(default)]
    pub state: NodeState,
    /// Logs and snapshots from before milestone 4 do not have it.
    #[serde(default)]
    pub commands: CommandSet,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeState {
    #[default]
    Up,
    /// It was silent for too long. It gets no chunks until it checks in again.
    Down,
}

/// Nodes that can fail together, such as those on one machine, share a failure domain.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FailureDomain(String);

impl FailureDomain {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What every node tells the leader once a second.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckIn {
    pub node_id: NodeId,
    pub node: Node,
    /// The epoch of the newest map that it has.
    pub epoch: Epoch,
    /// The time by its own clock.
    pub time: Timestamp,
    pub counters: Counters,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counters {
    pub chunks: u64,
    pub bytes: u64,
    /// The chunks that it has handed out since it started.
    pub reads: u64,
    /// `None` until it has compared its disk with the list of live chunks.
    pub missing: Option<Missing>,
}

/// The copies that should be on a node, or on all of them together, and are not.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Missing {
    pub copies: u64,
    /// The part of them that cannot be fetched, because no other node that answers has the chunk.
    /// Each chunk counts once for every node that lacks it.
    pub lost: u64,
}

impl Sum for Missing {
    fn sum<I: Iterator<Item = Self>>(parts: I) -> Self {
        parts.fold(Self::default(), |total, part| Self {
            copies: total.copies.saturating_add(part.copies),
            lost: total.lost.saturating_add(part.lost),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckInAnswer {
    Accepted(News),
    /// The map has this other instance under the node's number.
    NumberTaken(InstanceId),
}

/// What the leader tells every node that asks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct News {
    /// `None` if the node has the newest map already.
    pub newer_map: Option<ClusterMap>,
    /// Nodes that have been silent for a while, but are not marked Down yet.
    pub suspects: BTreeSet<NodeId>,
    /// Whatever was read from an earlier position may be out of date.
    pub last_video_change: LogPosition,
}
