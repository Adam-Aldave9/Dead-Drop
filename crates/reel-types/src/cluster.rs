use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{Epoch, InstanceId, NodeId, Timestamp};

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
    /// The chunks that it has read for others since it started.
    pub reads: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckInAnswer {
    UpToDate,
    NewerMap(ClusterMap),
    /// The map has this other instance under the node's number.
    NumberTaken(InstanceId),
}
