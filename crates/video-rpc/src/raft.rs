use std::{iter, sync::Arc, time::Duration};

use bytes::Bytes;
use futures_util::stream;
use serde::{Serialize, de::DeserializeOwned};
use tonic::{Request, Response, Status, Streaming};
use tracing::error;
use video_env::{BoxFuture, Env};
use video_types::{InstanceId, LogPosition, NodeId, Timestamp};

use crate::{
    InvalidAddress, Malformed, RaftError, RpcError,
    convert::{bytes, instance_id},
    link::Link,
    pieces,
    proto::{
        self, IdentifyRequest, RaftAnswer, RaftMessage, SnapshotHeader, SnapshotPart,
        raft_client::RaftClient, raft_server, snapshot_part,
    },
};

/// Enough for 32 entries that each commit the largest possible file, or all the jobs of a plan.
pub(crate) const MAX_MESSAGE_SIZE: usize = 64 * 1024 * 1024;

/// The receiver holds a whole snapshot in memory. This is enough for 60,000 GiB of originals, or for
/// the renditions of 4,000 hours.
const MAX_SNAPSHOT_SIZE: u64 = 1024 * 1024 * 1024;

/// A Raft message or its answer. This crate only carries them, so it need not know their types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Json(Bytes);

impl Json {
    pub fn of(message: &impl Serialize) -> Result<Self, serde_json::Error> {
        Ok(Self(serde_json::to_vec(message)?.into()))
    }

    #[expect(clippy::len_without_is_empty, reason = "JSON is never empty")]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn read<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_slice(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    pub node_id: NodeId,
    pub instance_id: InstanceId,
    /// Stays true for good, also while the group has no leader.
    pub in_group: bool,
    /// The time by the node's own clock.
    pub time: Timestamp,
}

pub type RaftReply<'a> = BoxFuture<'a, Result<Json, RaftError>>;

/// Answers the Raft messages of other nodes.
pub trait Raft: Send + Sync {
    /// Messages for any other instance are refused before they get here.
    fn instance_id(&self) -> InstanceId;

    /// How much of the log this node has applied.
    fn position(&self) -> LogPosition;

    fn identify(&self) -> BoxFuture<'_, Result<Identity, RaftError>>;

    fn append(&self, message: Json) -> RaftReply<'_>;

    fn vote(&self, message: Json) -> RaftReply<'_>;

    fn pre_vote(&self, message: Json) -> RaftReply<'_>;

    fn transfer_leader(&self, message: Json) -> RaftReply<'_>;

    fn install_snapshot(&self, header: Json, data: Bytes) -> RaftReply<'_>;
}

/// Sends Raft messages to one other node. It has a connection of its own, so that a large
/// chunk cannot hold up a heartbeat. It never repeats a message, because Raft does.
pub struct RemoteRaft {
    link: Link,
}

impl RemoteRaft {
    /// Call this on a Tokio runtime. It connects once there is something to send.
    pub fn new(env: Env, address: &str) -> Result<Self, InvalidAddress> {
        Ok(Self {
            link: Link::new(env, address)?,
        })
    }

    pub async fn identify(&self, limit: Duration) -> Result<Identity, RpcError> {
        let mut client = self.client();
        let call = async { Ok(client.identify(IdentifyRequest {}).await?.into_inner()) };
        Ok(self.link.once(limit, call).await?.try_into()?)
    }

    pub async fn append(
        &self,
        target: InstanceId,
        message: Json,
        limit: Duration,
    ) -> Result<Json, RpcError> {
        let mut client = self.client();
        self.send(limit, client.append(envelope(target, message)))
            .await
    }

    pub async fn vote(
        &self,
        target: InstanceId,
        message: Json,
        limit: Duration,
    ) -> Result<Json, RpcError> {
        let mut client = self.client();
        self.send(limit, client.vote(envelope(target, message)))
            .await
    }

    pub async fn pre_vote(
        &self,
        target: InstanceId,
        message: Json,
        limit: Duration,
    ) -> Result<Json, RpcError> {
        let mut client = self.client();
        self.send(limit, client.pre_vote(envelope(target, message)))
            .await
    }

    pub async fn transfer_leader(
        &self,
        target: InstanceId,
        message: Json,
        limit: Duration,
    ) -> Result<Json, RpcError> {
        let mut client = self.client();
        self.send(limit, client.transfer_leader(envelope(target, message)))
            .await
    }

    /// `limit` is for the whole snapshot.
    pub async fn install_snapshot(
        &self,
        target: InstanceId,
        header: Json,
        data: Bytes,
        limit: Duration,
    ) -> Result<Json, RpcError> {
        let header = SnapshotHeader {
            target: bytes(target.as_bytes()),
            json: header.0,
            size: data.len() as u64,
        };
        let parts = iter::once(snapshot_part::Part::Header(header))
            .chain(pieces::split(data).map(snapshot_part::Part::Data))
            .map(|part| SnapshotPart { part: Some(part) });
        let mut client = self.client();
        self.send(limit, client.install_snapshot(stream::iter(parts)))
            .await
    }

    fn client(&self) -> RaftClient<tonic::transport::Channel> {
        RaftClient::new(self.link.channel())
    }

    async fn send(
        &self,
        limit: Duration,
        call: impl Future<Output = Result<Response<RaftAnswer>, Status>>,
    ) -> Result<Json, RpcError> {
        self.link
            .once(limit, async { Ok(Json(call.await?.into_inner().json)) })
            .await
    }
}

fn envelope(target: InstanceId, message: Json) -> RaftMessage {
    RaftMessage {
        target: bytes(target.as_bytes()),
        json: message.0,
    }
}

pub(crate) struct RaftService(pub(crate) Arc<dyn Raft>);

impl RaftService {
    fn open(&self, request: Request<RaftMessage>) -> Result<Json, Status> {
        let RaftMessage { target, json } = request.into_inner();
        self.check(&target)?;
        Ok(Json(json))
    }

    /// A node that lost its disk answers at the old address, but it has forgotten its votes and
    /// its log. It must not pass for the instance that made them.
    fn check(&self, target: &Bytes) -> Result<(), Status> {
        let (target, own) = (instance_id(target)?, self.0.instance_id());
        if target == own {
            return Ok(());
        }
        let refusal = format!("the message is for instance {target}, but this is {own}");
        Err(Status::failed_precondition(refusal))
    }
}

#[tonic::async_trait]
impl raft_server::Raft for RaftService {
    async fn identify(
        &self,
        _: Request<IdentifyRequest>,
    ) -> Result<Response<proto::Identity>, Status> {
        let identity = self.0.identify().await.map_err(|error| failure(&error))?;
        Ok(Response::new(identity.into()))
    }

    async fn append(&self, request: Request<RaftMessage>) -> Result<Response<RaftAnswer>, Status> {
        answer(self.0.append(self.open(request)?)).await
    }

    async fn vote(&self, request: Request<RaftMessage>) -> Result<Response<RaftAnswer>, Status> {
        answer(self.0.vote(self.open(request)?)).await
    }

    async fn pre_vote(
        &self,
        request: Request<RaftMessage>,
    ) -> Result<Response<RaftAnswer>, Status> {
        answer(self.0.pre_vote(self.open(request)?)).await
    }

    async fn transfer_leader(
        &self,
        request: Request<RaftMessage>,
    ) -> Result<Response<RaftAnswer>, Status> {
        answer(self.0.transfer_leader(self.open(request)?)).await
    }

    async fn install_snapshot(
        &self,
        request: Request<Streaming<SnapshotPart>>,
    ) -> Result<Response<RaftAnswer>, Status> {
        let mut parts = request.into_inner();
        let first = parts.message().await?.and_then(|part| part.part);
        let Some(snapshot_part::Part::Header(header)) = first else {
            return Err(Malformed::Missing("header").into());
        };
        let size = usize::try_from(header.size)
            .ok()
            .filter(|_| header.size <= MAX_SNAPSHOT_SIZE)
            .ok_or(Malformed::TooLarge {
                size: header.size,
                limit: MAX_SNAPSHOT_SIZE,
            })?;
        let data = pieces::join::<_, Status>(&mut parts, size, |part| match part.part {
            Some(snapshot_part::Part::Data(data)) => Some(data),
            Some(snapshot_part::Part::Header(_)) | None => None,
        });
        // As in `put`, a refusal before the end of the call would make simulations unrepeatable.
        let data = data.await?;
        self.check(&header.target)?;
        answer(self.0.install_snapshot(Json(header.json), data)).await
    }
}

async fn answer(reply: RaftReply<'_>) -> Result<Response<RaftAnswer>, Status> {
    let Json(json) = reply.await.map_err(|error| failure(&error))?;
    Ok(Response::new(RaftAnswer { json }))
}

fn failure(error: &RaftError) -> Status {
    error!(
        error = error as &dyn std::error::Error,
        "cannot answer a Raft message"
    );
    match error {
        RaftError::Json(_) => Status::invalid_argument(error.to_string()),
        RaftError::Stopped(_) => Status::unavailable(error.to_string()),
    }
}
