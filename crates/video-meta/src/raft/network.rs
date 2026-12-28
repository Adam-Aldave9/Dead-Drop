use std::time::Duration;

use bytes::Bytes;
use openraft::{
    OptionalSend, RaftNetworkFactory, RaftNetworkV2,
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::RPCOption,
    raft::{
        AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult,
        TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
    },
};
use video_env::{Env, JobLost};
use video_rpc::{InvalidAddress, Json, RemoteRaft, RpcError};
use video_types::InstanceId;

use super::{Member, Snapshot, TypeConfig, Vote};

/// openraft suggests 0.1 s, but a slow disk can need longer for every single attempt, and then
/// the entries would never get through. A node that vanished is noticed sooner, by its connection.
const APPEND_TIME: Duration = Duration::from_secs(10);

/// Connects openraft to the other nodes.
pub(super) struct Network {
    env: Env,
}

impl Network {
    pub(super) fn new(env: Env) -> Self {
        Self { env }
    }
}

impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = Peer;

    /// openraft asks for one client each for entries, heartbeats and snapshots. They share no
    /// connection, so a large transfer cannot hold up a heartbeat.
    async fn new_client(&mut self, target: InstanceId, member: &Member) -> Peer {
        Peer {
            env: self.env.clone(),
            target,
            raft: RemoteRaft::new(self.env.clone(), &member.address),
        }
    }
}

pub(super) struct Peer {
    env: Env,
    target: InstanceId,
    raft: Result<RemoteRaft, InvalidAddress>,
}

#[derive(Debug, thiserror::Error)]
enum CallError {
    #[error(transparent)]
    Address(#[from] InvalidAddress),
    #[error("cannot write the message or read its answer")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Rpc(#[from] RpcError),
    #[error(transparent)]
    JobLost(#[from] JobLost),
}

/// openraft waits a moment before it calls an unreachable node again.
impl From<CallError> for RPCError<TypeConfig> {
    fn from(error: CallError) -> Self {
        Unreachable::new(&error).into()
    }
}

impl From<CallError> for StreamingError<TypeConfig> {
    fn from(error: CallError) -> Self {
        Unreachable::new(&error).into()
    }
}

impl Peer {
    fn raft(&self) -> Result<&RemoteRaft, CallError> {
        self.raft.as_ref().map_err(|error| error.clone().into())
    }

    async fn append(
        &self,
        request: AppendEntriesRequest<TypeConfig>,
    ) -> Result<StreamAppendResult<TypeConfig>, CallError> {
        let message = if request.entries.is_empty() {
            Json::of(&request)
        } else {
            self.env.blocking(move || Json::of(&request)).await?
        };
        let answer = self.raft()?.append(self.target, message?, APPEND_TIME);
        Ok(answer.await?.read()?)
    }

    async fn vote(
        &self,
        request: VoteRequest<TypeConfig>,
        limit: Duration,
    ) -> Result<VoteResponse<TypeConfig>, CallError> {
        let message = Json::of(&request)?;
        let answer = self.raft()?.vote(self.target, message, limit);
        Ok(answer.await?.read()?)
    }

    async fn pre_vote(
        &self,
        request: VoteRequest<TypeConfig>,
        limit: Duration,
    ) -> Result<VoteResponse<TypeConfig>, CallError> {
        let message = Json::of(&request)?;
        let answer = self.raft()?.pre_vote(self.target, message, limit);
        Ok(answer.await?.read()?)
    }

    async fn transfer_leader(
        &self,
        request: TransferLeaderRequest<TypeConfig>,
        limit: Duration,
    ) -> Result<TransferLeaderResponse<TypeConfig>, CallError> {
        let message = Json::of(&request)?;
        let answer = self.raft()?.transfer_leader(self.target, message, limit);
        Ok(answer.await?.read()?)
    }

    async fn install_snapshot(
        &self,
        vote: Vote,
        snapshot: Snapshot,
        limit: Duration,
    ) -> Result<SnapshotResponse<TypeConfig>, CallError> {
        let header = Json::of(&(vote, snapshot.meta))?;
        let raft = self.raft()?;
        let answer = raft.install_snapshot(self.target, header, snapshot.snapshot, limit);
        Ok(answer.await?.read()?)
    }
}

impl RaftNetworkV2<TypeConfig> for Peer {
    type SnapshotData = Bytes;

    async fn append_entries(
        &mut self,
        request: AppendEntriesRequest<TypeConfig>,
        _: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        Ok(self.append(request).await?.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        request: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        Ok(Peer::vote(self, request, option.soft_ttl()).await?)
    }

    async fn pre_vote(
        &mut self,
        request: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        Ok(Peer::pre_vote(self, request, option.soft_ttl()).await?)
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        tokio::select! {
            closed = cancel => Err(closed.into()),
            answer = self.install_snapshot(vote, snapshot, option.soft_ttl()) => Ok(answer?),
        }
    }

    async fn transfer_leader(
        &mut self,
        request: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        Ok(Peer::transfer_leader(self, request, option.soft_ttl()).await?)
    }
}
