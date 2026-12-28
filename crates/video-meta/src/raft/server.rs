use bytes::Bytes;
use openraft::{errors::RaftError as OpenRaftError, raft::StreamAppendResult};
use video_env::BoxFuture;
use video_rpc::{Identity, Json, Raft, RaftError, RaftReply};
use video_types::{InstanceId, LogPosition};

use super::{RaftMetadata, Snapshot, TypeConfig};

/// Reading a message as long as this can take longer than an async thread should be held.
const LARGE_MESSAGE: usize = 256 * 1024;

fn stopped(error: impl Into<OpenRaftError<TypeConfig>>) -> RaftError {
    RaftError::Stopped(error.into().into())
}

impl Raft for RaftMetadata {
    fn instance_id(&self) -> InstanceId {
        self.instance_id
    }

    fn position(&self) -> LogPosition {
        self.state.position()
    }

    fn identify(&self) -> BoxFuture<'_, Result<Identity, RaftError>> {
        Box::pin(async move {
            Ok(Identity {
                node_id: self.node_id,
                instance_id: self.instance_id,
                in_group: self.raft.is_initialized().await.map_err(stopped)?,
                time: self.env.clock.now(),
            })
        })
    }

    fn append(&self, message: Json) -> RaftReply<'_> {
        Box::pin(async move {
            let request = if message.len() < LARGE_MESSAGE {
                message.read()?
            } else {
                let read = self.env.blocking(move || message.read()).await;
                read.map_err(|error| RaftError::Stopped(error.into()))??
            };
            let result = self.raft.append_entries(request).await.map_err(stopped)?;
            // This form lacks openraft's hint about the log, which cannot be sent as JSON.
            let result: StreamAppendResult<TypeConfig> = result.map_err(Into::into);
            Ok(Json::of(&result)?)
        })
    }

    fn vote(&self, message: Json) -> RaftReply<'_> {
        Box::pin(async move {
            let answer = self.raft.vote(message.read()?).await;
            Ok(Json::of(&answer.map_err(stopped)?)?)
        })
    }

    fn pre_vote(&self, message: Json) -> RaftReply<'_> {
        Box::pin(async move {
            let answer = self.raft.pre_vote(message.read()?).await;
            Ok(Json::of(&answer.map_err(stopped)?)?)
        })
    }

    fn transfer_leader(&self, message: Json) -> RaftReply<'_> {
        Box::pin(async move {
            let answer = self.raft.handle_transfer_leader(message.read()?).await;
            Ok(Json::of(&answer.map_err(stopped)?)?)
        })
    }

    fn install_snapshot(&self, header: Json, snapshot: Bytes) -> RaftReply<'_> {
        Box::pin(async move {
            let (vote, meta) = header.read()?;
            let snapshot = Snapshot { meta, snapshot };
            let answer = self.raft.install_full_snapshot(vote, snapshot).await;
            Ok(Json::of(&answer.map_err(stopped)?)?)
        })
    }
}
