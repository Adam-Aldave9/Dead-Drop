use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{Epoch, InstanceId, NodeId};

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
