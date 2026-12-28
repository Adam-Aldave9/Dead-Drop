use std::{collections::BTreeMap, time::Duration};

use openraft::errors::{InitializeError, RaftError};
use tracing::info;
use video_rpc::{InvalidAddress, RemoteRaft, RpcError};
use video_types::{InstanceId, NodeId};

use super::{Member, RaftMetadata, RaftMetadataError};

/// Only one node may create the group, or there could be two.
pub(super) const FOUNDER: NodeId = NodeId::new(1);
const ANSWER_TIME: Duration = Duration::from_secs(2);
const ASK_AGAIN_AFTER: Duration = Duration::from_secs(1);

type Members = BTreeMap<InstanceId, Member>;

#[derive(Debug, thiserror::Error)]
pub(super) enum Obstacle {
    #[error("node {0} does not answer: {1}")]
    NoAnswer(NodeId, RpcError),
    #[error("the address of node {0} leads to another node")]
    WrongNode(NodeId),
    #[error("node {0} already belongs to a group")]
    InGroup(NodeId),
    #[error("node {0} runs on a copy of another node's disk")]
    CopiedDisk(NodeId),
}

impl RaftMetadata {
    /// Node 1 creates the group once every node has answered and none belongs to a group. If it
    /// has lost its disk, the others do, so it never creates a second one.
    ///
    /// This waits for as long as that takes, and returns at once on every other node. It can be
    /// dropped at any time.
    pub async fn create_group(&self) -> Result<(), RaftMetadataError> {
        if self.node_id != FOUNDER {
            return Ok(());
        }
        let nodes = self.candidates()?;
        let mut last_reason = String::new();
        while !self.raft.is_initialized().await? {
            match self.find_members(&nodes).await {
                Ok(members) => return self.initialize(members).await,
                Err(obstacle) => {
                    let reason = obstacle.to_string();
                    if reason != last_reason {
                        info!(%reason, "cannot create the metadata group yet");
                        last_reason = reason;
                    }
                }
            }
            self.env.clock.sleep(ASK_AGAIN_AFTER).await;
        }
        Ok(())
    }

    pub(super) fn candidates(&self) -> Result<Vec<(Member, RemoteRaft)>, InvalidAddress> {
        let nodes = self.nodes.iter().map(|(node_id, address)| {
            let member = Member {
                node_id: *node_id,
                address: address.clone(),
            };
            Ok((member, RemoteRaft::new(self.env.clone(), address)?))
        });
        nodes.collect()
    }

    /// Asks this node as well, because its own address could lead to another one.
    pub(super) async fn find_members(
        &self,
        nodes: &[(Member, RemoteRaft)],
    ) -> Result<Members, Obstacle> {
        let mut members = Members::new();
        for (member, raft) in nodes {
            let node_id = member.node_id;
            let identity = raft
                .identify(ANSWER_TIME)
                .await
                .map_err(|error| Obstacle::NoAnswer(node_id, error))?;
            let is_self = identity.instance_id == self.instance_id;
            if identity.node_id != node_id || (node_id == self.node_id && !is_self) {
                return Err(Obstacle::WrongNode(node_id));
            }
            if identity.in_group {
                return Err(Obstacle::InGroup(node_id));
            }
            if members
                .insert(identity.instance_id, member.clone())
                .is_some()
            {
                return Err(Obstacle::CopiedDisk(node_id));
            }
        }
        Ok(members)
    }

    async fn initialize(&self, members: Members) -> Result<(), RaftMetadataError> {
        info!(?members, "creating the metadata group");
        match self.raft.initialize(members).await {
            // Not allowed means that this node belongs to a group by now.
            Ok(()) | Err(RaftError::APIError(InitializeError::NotAllowed(_))) => Ok(()),
            Err(RaftError::APIError(error)) => Err(RaftMetadataError::Refused(error.into())),
            Err(RaftError::Fatal(error)) => Err(error.into()),
        }
    }
}
