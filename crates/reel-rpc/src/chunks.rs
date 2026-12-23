use std::{iter, sync::Arc};

use bytes::Bytes;
use futures_util::{
    StreamExt,
    stream::{self, BoxStream},
};
use reel_env::Env;
use reel_types::{ChunkId, Chunks, MAX_CHUNK_SIZE, Reply, StoreError};
use tonic::{Request, Response, Status, Streaming};

use crate::{
    InvalidAddress, Malformed, RpcError,
    convert::{bytes, chunk_id},
    link::Link,
    pieces,
    proto::{
        ConfirmReply, ConfirmRequest, GetPart, GetRequest, PutHeader, PutPart, PutReply, PutResult,
        StoredSize, chunks_client::ChunksClient, chunks_server, get_part, put_part,
    },
    server::failure,
};

/// The chunks of one other node.
pub struct RemoteChunks {
    link: Link,
}

impl RemoteChunks {
    /// Call this on a Tokio runtime. It connects once there is something to ask.
    pub fn new(env: Env, address: &str) -> Result<Self, InvalidAddress> {
        Ok(Self {
            link: Link::new(env, address)?,
        })
    }

    async fn put(&self, id: ChunkId, data: Bytes) -> Result<PutResult, RpcError> {
        let header = PutHeader {
            id: bytes(id.as_bytes()),
            size: chunk_size(data.len() as u64)?,
        };
        let parts = iter::once(put_part::Part::Header(header))
            .chain(pieces::split(data).map(put_part::Part::Data))
            .map(|part| PutPart { part: Some(part) })
            .collect::<Vec<_>>();
        let reply = self
            .link
            .call(parts, |channel, parts| async move {
                let parts = stream::iter(parts);
                Ok(ChunksClient::new(channel).put(parts).await?.into_inner())
            })
            .await?;
        Ok(reply.result())
    }

    async fn get(&self, id: ChunkId) -> Result<Option<Bytes>, RpcError> {
        let request = GetRequest {
            id: bytes(id.as_bytes()),
        };
        self.link
            .call(request, |channel, request| async move {
                let reply = ChunksClient::new(channel).get(request).await?;
                read_chunk(reply.into_inner()).await
            })
            .await
    }

    async fn confirm(&self, ids: Vec<ChunkId>) -> Result<Vec<Option<u32>>, RpcError> {
        let request = ConfirmRequest {
            ids: ids.iter().map(|id| bytes(id.as_bytes())).collect(),
        };
        let reply = self
            .link
            .call(request, |channel, request| async move {
                let reply = ChunksClient::new(channel).confirm(request).await?;
                Ok(reply.into_inner())
            })
            .await?;
        if reply.sizes.len() != ids.len() {
            return Err(RpcError::Malformed(Malformed::AnswerCount {
                expected: ids.len(),
                actual: reply.sizes.len(),
            }));
        }
        Ok(reply.sizes.into_iter().map(|stored| stored.size).collect())
    }
}

impl Chunks for RemoteChunks {
    fn put(&self, id: ChunkId, data: Bytes) -> Reply<'_, ()> {
        Box::pin(async move {
            match self.put(id, data).await? {
                PutResult::Stored => Ok(()),
                PutResult::WrongHash => Err(StoreError::WrongHash(id)),
                PutResult::Full => Err(StoreError::Full),
                PutResult::Unspecified => {
                    Err(RpcError::Malformed(Malformed::Missing("result")).into())
                }
            }
        })
    }

    fn get(&self, id: ChunkId) -> Reply<'_, Bytes> {
        Box::pin(async move {
            let data = self.get(id).await?.ok_or(StoreError::NotFound(id))?;
            let received = data.clone();
            let hash = self.link.blocking(move || ChunkId::of(&received)).await?;
            if hash == id {
                Ok(data)
            } else {
                Err(StoreError::WrongHash(id))
            }
        })
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        Box::pin(async move { Ok(self.confirm(ids).await?) })
    }
}

async fn read_chunk(mut parts: Streaming<GetPart>) -> Result<Option<Bytes>, RpcError> {
    let first = parts.message().await?.and_then(|part| part.part);
    let Some(get_part::Part::Size(stored)) = first else {
        return Err(Malformed::Missing("size").into());
    };
    let Some(size) = stored.size else {
        return Ok(None);
    };
    let size = chunk_size(size.into())?;
    let data = pieces::join::<_, RpcError>(&mut parts, size as usize, |part| match part.part {
        Some(get_part::Part::Data(data)) => Some(data),
        Some(get_part::Part::Size(_)) | None => None,
    });
    Ok(Some(data.await?))
}

pub(crate) struct ChunksService(pub(crate) Arc<dyn Chunks>);

#[tonic::async_trait]
impl chunks_server::Chunks for ChunksService {
    type GetStream = BoxStream<'static, Result<GetPart, Status>>;

    async fn put(
        &self,
        request: Request<Streaming<PutPart>>,
    ) -> Result<Response<PutReply>, Status> {
        let mut parts = request.into_inner();
        let first = parts.message().await?.and_then(|part| part.part);
        let Some(put_part::Part::Header(header)) = first else {
            return Err(Malformed::Missing("header").into());
        };
        let id = chunk_id(&header.id)?;
        let size = chunk_size(header.size.into())?;
        let data = pieces::join::<_, Status>(&mut parts, size as usize, |part| match part.part {
            Some(put_part::Part::Data(data)) => Some(data),
            Some(put_part::Part::Header(_)) | None => None,
        });
        let result = match self.0.put(id, data.await?).await {
            Ok(()) => PutResult::Stored,
            Err(StoreError::WrongHash(_)) => PutResult::WrongHash,
            Err(StoreError::Full) => PutResult::Full,
            Err(
                error @ (StoreError::NotFound(_)
                | StoreError::Unavailable(_)
                | StoreError::Failed(_)),
            ) => {
                return Err(failure(&error));
            }
        };
        Ok(Response::new(PutReply {
            result: result.into(),
        }))
    }

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<Self::GetStream>, Status> {
        let id = chunk_id(&request.into_inner().id)?;
        let data = match self.0.get(id).await {
            Ok(data) => Some(data),
            Err(StoreError::NotFound(_)) => None,
            Err(
                error @ (StoreError::WrongHash(_)
                | StoreError::Full
                | StoreError::Unavailable(_)
                | StoreError::Failed(_)),
            ) => {
                return Err(failure(&error));
            }
        };
        let size = match &data {
            Some(data) => Some(chunk_size(data.len() as u64)?),
            None => None,
        };
        let parts = iter::once(get_part::Part::Size(StoredSize { size }))
            .chain(pieces::split(data.unwrap_or_default()).map(get_part::Part::Data))
            .map(|part| Ok(GetPart { part: Some(part) }));
        Ok(Response::new(stream::iter(parts).boxed()))
    }

    async fn confirm(
        &self,
        request: Request<ConfirmRequest>,
    ) -> Result<Response<ConfirmReply>, Status> {
        let ids = request.into_inner().ids;
        let ids = ids.iter().map(chunk_id).collect::<Result<_, _>>()?;
        let sizes = self.0.confirm(ids).await.map_err(|error| failure(&error))?;
        Ok(Response::new(ConfirmReply {
            sizes: sizes.into_iter().map(|size| StoredSize { size }).collect(),
        }))
    }
}

fn chunk_size(size: u64) -> Result<u32, Malformed> {
    let limit = u64::from(MAX_CHUNK_SIZE);
    u32::try_from(size)
        .ok()
        .filter(|size| *size <= MAX_CHUNK_SIZE)
        .ok_or(Malformed::TooLarge { size, limit })
}
