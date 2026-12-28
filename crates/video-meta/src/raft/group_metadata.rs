use std::{collections::BTreeMap, sync::Arc};

use video_rpc::{InvalidAddress, RemoteMetadata};
use video_types::{
    Change, Metadata, NodeId, Outcome, Processing, Reply, RequestId, StoreError, Upload, UploadId,
    Video, VideoId,
};

use super::{RaftMetadata, RaftMetadataError};

/// The metadata as a client of this node sees it. What only the leader can answer, this asks it
/// once. If that fails, the client has to repeat the request, with the same ID.
///
/// Other nodes must get their answers from [`RaftMetadata`] instead. Otherwise two nodes that
/// each take the other for the leader would pass a request back and forth.
pub struct GroupMetadata {
    pub(super) local: Arc<RaftMetadata>,
    pub(super) others: BTreeMap<NodeId, RemoteMetadata>,
}

impl GroupMetadata {
    /// Call this on a Tokio runtime. It connects once there is something to ask.
    pub fn new(local: Arc<RaftMetadata>) -> Result<Self, InvalidAddress> {
        let others = local
            .nodes
            .iter()
            .filter(|(node_id, _)| **node_id != local.node_id)
            .map(|(node_id, address)| {
                Ok((*node_id, RemoteMetadata::new(local.env.clone(), address)?))
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { local, others })
    }

    pub(super) async fn or_ask_leader<'a, T>(
        &'a self,
        answer: Result<T, RaftMetadataError>,
        ask: impl FnOnce(&'a RemoteMetadata) -> Reply<'a, T>,
    ) -> Result<T, StoreError> {
        let leader = match &answer {
            Err(RaftMetadataError::NotLeader { leader }) => {
                leader.and_then(|leader| self.others.get(&leader))
            }
            _ => None,
        };
        match leader {
            Some(leader) => ask(leader).await,
            None => Ok(answer?),
        }
    }
}

impl Metadata for GroupMetadata {
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome> {
        Box::pin(async move {
            let answer = self.local.propose(request_id, change.clone()).await;
            self.or_ask_leader(answer, |leader| {
                Metadata::propose(leader, request_id, change)
            })
            .await
        })
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        Box::pin(async move {
            let answer = self.local.video(id).await;
            self.or_ask_leader(answer, |leader| Metadata::video(leader, id))
                .await
        })
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        Metadata::videos(&*self.local)
    }

    fn processing(&self, id: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        Box::pin(async move {
            let answer = self.local.processing(id).await;
            self.or_ask_leader(answer, |leader| Metadata::processing(leader, id))
                .await
        })
    }

    fn upload(&self, id: UploadId) -> Reply<'_, Option<Upload>> {
        Box::pin(async move {
            let answer = self.local.upload(id).await;
            self.or_ask_leader(answer, |leader| Metadata::upload(leader, id))
                .await
        })
    }
}
