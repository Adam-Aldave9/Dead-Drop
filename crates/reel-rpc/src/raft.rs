use std::{iter, sync::Arc, time::Duration};

use bytes::Bytes;
use futures_util::stream;
use reel_env::{BoxFuture, Env};
use serde::{Serialize, de::DeserializeOwned};
use tonic::{Request, Response, Status, Streaming};
use tracing::error;

use crate::{
    InvalidAddress, Malformed, RaftError, RpcError,
    link::Link,
    pieces,
    proto::{
        RaftMessage, SnapshotHeader, SnapshotPart, raft_client::RaftClient, raft_server,
        snapshot_part,
    },
};

/// The receiver holds a whole snapshot in memory. This is enough for 60,000 GiB of video.
const MAX_SNAPSHOT_SIZE: u64 = 1024 * 1024 * 1024;

/// A Raft message or its answer. This crate only carries them, so it need not know their types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Json(Bytes);

impl Json {
    pub fn of(message: &impl Serialize) -> Result<Self, serde_json::Error> {
        Ok(Self(serde_json::to_vec(message)?.into()))
    }

    pub fn read<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_slice(&self.0)
    }
}

pub type RaftReply<'a> = BoxFuture<'a, Result<Json, RaftError>>;

/// Answers the Raft messages of other nodes.
pub trait Raft: Send + Sync {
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

    pub async fn append(&self, message: Json, limit: Duration) -> Result<Json, RpcError> {
        let mut client = self.client();
        self.send(limit, client.append(RaftMessage::from(message)))
            .await
    }

    pub async fn vote(&self, message: Json, limit: Duration) -> Result<Json, RpcError> {
        let mut client = self.client();
        self.send(limit, client.vote(RaftMessage::from(message)))
            .await
    }

    pub async fn pre_vote(&self, message: Json, limit: Duration) -> Result<Json, RpcError> {
        let mut client = self.client();
        self.send(limit, client.pre_vote(RaftMessage::from(message)))
            .await
    }

    pub async fn transfer_leader(&self, message: Json, limit: Duration) -> Result<Json, RpcError> {
        let mut client = self.client();
        self.send(limit, client.transfer_leader(RaftMessage::from(message)))
            .await
    }

    /// `limit` is for the whole snapshot.
    pub async fn install_snapshot(
        &self,
        header: Json,
        data: Bytes,
        limit: Duration,
    ) -> Result<Json, RpcError> {
        let header = SnapshotHeader {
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
        call: impl Future<Output = Result<Response<RaftMessage>, Status>>,
    ) -> Result<Json, RpcError> {
        self.link
            .once(limit, async { Ok(Json(call.await?.into_inner().json)) })
            .await
    }
}

impl From<Json> for RaftMessage {
    fn from(message: Json) -> Self {
        Self { json: message.0 }
    }
}

pub(crate) struct RaftService(pub(crate) Arc<dyn Raft>);

#[tonic::async_trait]
impl raft_server::Raft for RaftService {
    async fn append(&self, request: Request<RaftMessage>) -> Result<Response<RaftMessage>, Status> {
        answer(self.0.append(message(request))).await
    }

    async fn vote(&self, request: Request<RaftMessage>) -> Result<Response<RaftMessage>, Status> {
        answer(self.0.vote(message(request))).await
    }

    async fn pre_vote(
        &self,
        request: Request<RaftMessage>,
    ) -> Result<Response<RaftMessage>, Status> {
        answer(self.0.pre_vote(message(request))).await
    }

    async fn transfer_leader(
        &self,
        request: Request<RaftMessage>,
    ) -> Result<Response<RaftMessage>, Status> {
        answer(self.0.transfer_leader(message(request))).await
    }

    async fn install_snapshot(
        &self,
        request: Request<Streaming<SnapshotPart>>,
    ) -> Result<Response<RaftMessage>, Status> {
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
        answer(self.0.install_snapshot(Json(header.json), data.await?)).await
    }
}

fn message(request: Request<RaftMessage>) -> Json {
    Json(request.into_inner().json)
}

async fn answer(reply: RaftReply<'_>) -> Result<Response<RaftMessage>, Status> {
    match reply.await {
        Ok(answer) => Ok(Response::new(answer.into())),
        Err(error) => {
            error!(
                error = &error as &dyn std::error::Error,
                "cannot answer a Raft message"
            );
            Err(match error {
                RaftError::Json(_) => Status::invalid_argument(error.to_string()),
                RaftError::Stopped(_) => Status::unavailable(error.to_string()),
            })
        }
    }
}
