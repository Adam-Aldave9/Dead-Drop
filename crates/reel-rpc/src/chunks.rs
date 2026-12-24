use std::{
    iter,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use bytes::Bytes;
use futures_util::{
    StreamExt,
    stream::{self, BoxStream},
};
use reel_env::Env;
use reel_types::{
    ChunkId, Chunks, ClusterMap, Epoch, MAX_CHUNK_SIZE, NodeChunks, Reply, StoreError,
};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore},
    time::Instant,
};
use tonic::{Request, Response, Status, Streaming, transport::Channel};

use crate::{
    InvalidAddress, KnownMap, Malformed, RpcError,
    convert::{bytes, chunk_id},
    link::{CALL_TIME, Link},
    pace::Pace,
    pieces,
    proto::{
        self, ConfirmReply, ConfirmRequest, GetHeader, GetPart, GetRequest, HaveReply, HaveRequest,
        PutHeader, PutPart, PutReply, PutResult, StoredChunks, StoredSize, StoredSizes,
        chunks_client::ChunksClient, chunks_server, confirm_reply, get_part, have_reply, put_part,
        put_reply,
    },
    server::failure,
};

/// More writes than this wait for their turn at the disk.
const WRITES: usize = 32;

/// A node is avoided for this long after it failed.
const TIME_TO_RECOVER: Duration = Duration::from_secs(5);

/// The chunks of one other node.
pub struct RemoteChunks {
    link: Link,
    map: Arc<KnownMap>,
    pub(crate) failed_read: LastFailure,
    /// Kept apart, because a full disk still serves reads, and a slow read says little about writes.
    pub(crate) failed_write: LastFailure,
}

/// When a node last failed at something, or took too long.
#[derive(Default)]
pub(crate) struct LastFailure(Mutex<Option<Instant>>);

impl LastFailure {
    pub(crate) fn note(&self, now: Instant) {
        *self.lock() = Some(now);
    }

    pub(crate) fn is_recent(&self, now: Instant) -> bool {
        self.lock().is_some_and(|last| now < last + TIME_TO_RECOVER)
    }

    fn lock(&self) -> MutexGuard<'_, Option<Instant>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl RemoteChunks {
    /// Call this on a Tokio runtime. It connects once there is something to ask.
    pub fn new(env: Env, address: &str, map: Arc<KnownMap>) -> Result<Self, InvalidAddress> {
        Ok(Self {
            link: Link::new(env, address)?,
            map,
            failed_read: LastFailure::default(),
            failed_write: LastFailure::default(),
        })
    }

    pub(crate) fn running_calls(&self) -> usize {
        self.link.running_calls()
    }

    fn epoch(&self) -> Epoch {
        self.map.current().epoch
    }

    fn old_map(&self, newer: proto::ClusterMap) -> RpcError {
        match newer.try_into() {
            Ok(newer) => {
                self.map.learn(newer);
                RpcError::OldMap
            }
            Err(malformed) => RpcError::Malformed(malformed),
        }
    }

    async fn send(&self, epoch: Epoch, id: ChunkId, data: Bytes) -> Result<PutResult, RpcError> {
        let header = PutHeader {
            id: bytes(id.as_bytes()),
            size: chunk_size(data.len() as u64)?,
            epoch: epoch.get(),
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
        match reply.answer.ok_or(Malformed::Missing("answer"))? {
            put_reply::Answer::Result(result) => {
                Ok(PutResult::try_from(result).unwrap_or(PutResult::Unspecified))
            }
            put_reply::Answer::NewerMap(newer) => Err(self.old_map(newer)),
        }
    }

    /// Tries only once, for callers that have other nodes to ask. `arrived` hears of every piece.
    pub(crate) async fn read(&self, id: ChunkId, arrived: &Notify) -> Result<Bytes, StoreError> {
        let reading = read_chunk(self.link.channel(), get_request(id), arrived);
        let answer = self.link.once(CALL_TIME, reading).await?;
        self.check(id, answer).await
    }

    /// Also tries only once.
    pub(crate) async fn read_for_repair(&self, id: ChunkId) -> Result<Bytes, StoreError> {
        let request = GetRequest {
            for_repair: true,
            ..get_request(id)
        };
        let unheard = Notify::new();
        let reading = read_chunk(self.link.channel(), request, &unheard);
        let answer = self.link.once(CALL_TIME, reading).await?;
        self.check(id, answer).await
    }

    async fn check(
        &self,
        id: ChunkId,
        (epoch, data): (Epoch, Option<Bytes>),
    ) -> Result<Bytes, StoreError> {
        self.map.heard_of(epoch);
        let data = data.ok_or(StoreError::NotFound(id))?;
        let received = data.clone();
        let hash = self.link.blocking(move || ChunkId::of(&received)).await?;
        if hash == id {
            Ok(data)
        } else {
            Err(StoreError::WrongHash(id))
        }
    }

    async fn ask(&self, epoch: Epoch, ids: &[ChunkId]) -> Result<Vec<Option<u32>>, RpcError> {
        let request = ConfirmRequest {
            ids: ids.iter().map(|id| bytes(id.as_bytes())).collect(),
            epoch: epoch.get(),
        };
        let reply = self
            .link
            .call(request, |channel, request| async move {
                let reply = ChunksClient::new(channel).confirm(request).await?;
                Ok(reply.into_inner())
            })
            .await?;
        let sizes = match reply.answer.ok_or(Malformed::Missing("answer"))? {
            confirm_reply::Answer::Stored(stored) => stored.sizes,
            confirm_reply::Answer::NewerMap(newer) => return Err(self.old_map(newer)),
        };
        let sizes = one_for_each(ids, sizes)?;
        Ok(sizes.into_iter().map(|stored| stored.size).collect())
    }

    async fn ask_for_copies(
        &self,
        epoch: Option<Epoch>,
        ids: &[ChunkId],
    ) -> Result<Vec<bool>, RpcError> {
        let request = HaveRequest {
            ids: ids.iter().map(|id| bytes(id.as_bytes())).collect(),
            epoch: epoch.map(Epoch::get),
        };
        let reply = self
            .link
            .call(request, |channel, request| async move {
                Ok(ChunksClient::new(channel).have(request).await?.into_inner())
            })
            .await?;
        match reply.answer.ok_or(Malformed::Missing("answer"))? {
            have_reply::Answer::Stored(stored) => Ok(one_for_each(ids, stored.stored)?),
            have_reply::Answer::NewerMap(newer) => Err(self.old_map(newer)),
        }
    }

    /// `epoch` is that of the map which made this node a home of the chunk.
    pub(crate) async fn put_at(
        &self,
        epoch: Epoch,
        id: ChunkId,
        data: Bytes,
    ) -> Result<(), StoreError> {
        match self.send(epoch, id, data).await? {
            PutResult::Stored => Ok(()),
            PutResult::WrongHash => Err(StoreError::WrongHash(id)),
            PutResult::Full => Err(StoreError::Full),
            PutResult::Unspecified => Err(RpcError::Malformed(Malformed::Missing("result")).into()),
        }
    }

    pub(crate) async fn confirm_at(
        &self,
        epoch: Epoch,
        ids: &[ChunkId],
    ) -> Result<Vec<Option<u32>>, StoreError> {
        Ok(self.ask(epoch, ids).await?)
    }

    /// With an epoch, the node answers only if its own map has the same one. Without, it always does.
    pub(crate) async fn have_at(
        &self,
        epoch: Option<Epoch>,
        ids: &[ChunkId],
    ) -> Result<Vec<bool>, StoreError> {
        Ok(self.ask_for_copies(epoch, ids).await?)
    }
}

impl Chunks for RemoteChunks {
    fn put(&self, id: ChunkId, data: Bytes) -> Reply<'_, ()> {
        Box::pin(self.put_at(self.epoch(), id, data))
    }

    fn get(&self, id: ChunkId) -> Reply<'_, Bytes> {
        Box::pin(async move {
            let unheard = Notify::new();
            let reading = self.link.call(get_request(id), |channel, request| {
                read_chunk(channel, request, &unheard)
            });
            self.check(id, reading.await?).await
        })
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        Box::pin(async move { self.confirm_at(self.epoch(), &ids).await })
    }
}

impl NodeChunks for RemoteChunks {
    fn have(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<bool>> {
        Box::pin(async move { self.have_at(None, &ids).await })
    }
}

fn one_for_each<T>(ids: &[ChunkId], answers: Vec<T>) -> Result<Vec<T>, Malformed> {
    if answers.len() == ids.len() {
        Ok(answers)
    } else {
        Err(Malformed::AnswerCount {
            expected: ids.len(),
            actual: answers.len(),
        })
    }
}

fn get_request(id: ChunkId) -> GetRequest {
    GetRequest {
        id: bytes(id.as_bytes()),
        for_repair: false,
    }
}

async fn read_chunk(
    channel: Channel,
    request: GetRequest,
    arrived: &Notify,
) -> Result<(Epoch, Option<Bytes>), RpcError> {
    let reply = ChunksClient::new(channel).get(request).await?;
    let mut parts = reply.into_inner();
    let first = parts.message().await?.and_then(|part| part.part);
    let Some(get_part::Part::Header(header)) = first else {
        return Err(Malformed::Missing("header").into());
    };
    arrived.notify_one();
    let epoch = Epoch::new(header.epoch);
    let Some(size) = header.size else {
        return Ok((epoch, None));
    };
    let size = chunk_size(size.into())?;
    let data = pieces::join::<_, RpcError>(&mut parts, size as usize, |part| {
        arrived.notify_one();
        match part.part {
            Some(get_part::Part::Data(data)) => Some(data),
            Some(get_part::Part::Header(_)) | None => None,
        }
    });
    Ok((epoch, Some(data.await?)))
}

pub(crate) struct ChunksService {
    chunks: Arc<dyn NodeChunks>,
    map: Arc<KnownMap>,
    writes: Arc<Semaphore>,
    /// What this node sends for the repair of others.
    repairs: Pace,
}

/// Keeps its slot until the last copy of the data is gone. A write to disk goes on after
/// its caller has left, so a disk that hangs would otherwise fill the memory.
struct Written {
    data: Bytes,
    _slot: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for Written {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl ChunksService {
    pub(crate) fn new(chunks: Arc<dyn NodeChunks>, map: Arc<KnownMap>) -> Self {
        let writes = Arc::new(Semaphore::new(WRITES));
        let repairs = Pace::new(map.env().clone());
        Self {
            chunks,
            map,
            writes,
            repairs,
        }
    }

    /// Returns the newer map if the caller's is old. If this node's is old, or has not been confirmed
    /// since its start, it asks the leader first.
    async fn newer_map(&self, callers: u64) -> Result<Option<ClusterMap>, Status> {
        let callers = Epoch::new(callers);
        let map = self.map.reach(callers).await.map_err(|_| {
            Status::unavailable(format!(
                "cannot get a cluster map of epoch {callers} or later from the leader"
            ))
        })?;
        Ok((map.epoch > callers).then(|| ClusterMap::clone(&map)))
    }
}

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
        // An answer before the end of the call would make h2 reset it, and remember that for
        // 5 seconds of real time. Simulations could then not be repeated.
        let data = data.await?;
        if let Some(newer) = self.newer_map(header.epoch).await? {
            return Ok(Response::new(PutReply {
                answer: Some(put_reply::Answer::NewerMap(newer.into())),
            }));
        }
        let slot = Arc::clone(&self.writes).acquire_owned().await;
        let slot = slot.map_err(|closed| Status::internal(closed.to_string()))?;
        let data = Bytes::from_owner(Written { data, _slot: slot });
        let result = match self.chunks.put(id, data).await {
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
            answer: Some(put_reply::Answer::Result(result.into())),
        }))
    }

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<Self::GetStream>, Status> {
        let GetRequest { id, for_repair } = request.into_inner();
        let id = chunk_id(&id)?;
        let data = match self.chunks.get(id).await {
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
        if for_repair && let Some(data) = &data {
            self.repairs.wait_for(data.len()).await;
        }
        let header = GetHeader {
            size,
            epoch: self.map.current().epoch.get(),
        };
        let parts = iter::once(get_part::Part::Header(header))
            .chain(pieces::split(data.unwrap_or_default()).map(get_part::Part::Data))
            .map(|part| Ok(GetPart { part: Some(part) }));
        Ok(Response::new(stream::iter(parts).boxed()))
    }

    async fn confirm(
        &self,
        request: Request<ConfirmRequest>,
    ) -> Result<Response<ConfirmReply>, Status> {
        let ConfirmRequest { ids, epoch } = request.into_inner();
        let ids = ids.iter().map(chunk_id).collect::<Result<_, _>>()?;
        let answer = if let Some(newer) = self.newer_map(epoch).await? {
            confirm_reply::Answer::NewerMap(newer.into())
        } else {
            let sizes = self.chunks.confirm(ids).await;
            let sizes = sizes.map_err(|error| failure(&error))?.into_iter();
            confirm_reply::Answer::Stored(StoredSizes {
                sizes: sizes.map(|size| StoredSize { size }).collect(),
            })
        };
        Ok(Response::new(ConfirmReply {
            answer: Some(answer),
        }))
    }

    async fn have(&self, request: Request<HaveRequest>) -> Result<Response<HaveReply>, Status> {
        let HaveRequest { ids, epoch } = request.into_inner();
        let ids = ids.iter().map(chunk_id).collect::<Result<_, _>>()?;
        let newer = match epoch {
            Some(epoch) => self.newer_map(epoch).await?,
            None => None,
        };
        let answer = if let Some(newer) = newer {
            have_reply::Answer::NewerMap(newer.into())
        } else {
            let stored = self.chunks.have(ids).await;
            let stored = stored.map_err(|error| failure(&error))?;
            have_reply::Answer::Stored(StoredChunks { stored })
        };
        Ok(Response::new(HaveReply {
            answer: Some(answer),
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
