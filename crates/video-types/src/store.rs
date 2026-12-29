use std::{error::Error, pin::Pin, sync::Arc};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::{
    ChunkId, Epoch, FileKind, LeaseToken, LiveList, LogPosition, NodeId, Object, OwnerHash,
    Processing, RequestId, TimeWindow, Timestamp, UploadId, VideoId, api::ClusterStatus,
};

/// Boxed, so the gateway can hold each trait as `Arc<dyn _>`.
pub type Reply<'a, T> = Pin<Box<dyn Future<Output = Result<T, StoreError>> + Send + 'a>>;

/// The chunks of the whole cluster, whichever nodes have them.
pub trait Chunks: Send + Sync {
    fn put(&self, id: ChunkId, data: Bytes) -> Reply<'_, ()>;

    /// Never returns bytes that do not match the ID. `homes` only says which nodes to ask first.
    fn get(&self, id: ChunkId, homes: Homes) -> Reply<'_, ChunkCopy>;

    /// The size of each chunk that is safely stored, or `None`.
    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>>;
}

/// The chunks that one node keeps itself.
pub trait NodeChunks: Send + Sync {
    fn put(&self, id: ChunkId, data: Bytes) -> Reply<'_, ()>;

    /// Never returns bytes that do not match the ID.
    fn get(&self, id: ChunkId) -> Reply<'_, Bytes>;

    /// The size of each chunk that is safely stored, or `None`.
    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>>;

    /// Whether each chunk is safely stored. Unlike [`confirm`](Self::confirm), this does not count as
    /// a use by an upload.
    fn have(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<bool>>;
}

/// How many nodes should have a copy of a chunk. The first three are the same either way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Homes {
    Three,
    Five,
}

impl Homes {
    pub const fn count(self) -> usize {
        match self {
            Self::Three => 3,
            Self::Five => 5,
        }
    }
}

/// Whether so many people watch a video that its renditions should have five homes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Heat {
    Hot,
    Cool,
}

/// A good copy of a chunk, and the node that had it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkCopy {
    pub node: NodeId,
    pub data: Bytes,
}

pub trait Metadata: Send + Sync {
    /// The metadata layer adds the time, the deadline and any new IDs.
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome>;

    /// A video may be slightly out of date. `None` never is.
    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>>;

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>>;

    /// What has become of the video's original. It may be slightly out of date, too. `None` if there
    /// is no such video, or if its processing has not started.
    fn processing(&self, id: VideoId) -> Reply<'_, Option<Arc<Processing>>>;

    /// `None` if the upload is unknown or has expired.
    fn upload(&self, id: UploadId) -> Reply<'_, Option<Upload>>;
}

/// Says which chunks the videos and their renditions use. Only the leader of the metadata group can.
pub trait LiveLists: Send + Sync {
    /// The newest list, or `None` if it is still the one with the version that the caller has.
    fn live_list(&self, known: Option<LogPosition>) -> Reply<'_, Option<LiveList>>;
}

pub trait Cluster: Send + Sync {
    fn status(&self) -> Reply<'_, ClusterStatus>;
}

/// What a client asks for. The metadata layer turns it into a [`Command`](crate::Command).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    OpenUpload,
    CommitVideo {
        upload_id: UploadId,
        title: String,
        name: String,
        media_type: String,
        kind: FileKind,
        object: Object,
        owner: Option<OwnerHash>,
    },
    DeleteVideo {
        video_id: VideoId,
    },
    /// Starts the processing of a video that has none yet, or repeats the jobs that failed.
    StartProcessing {
        video_id: VideoId,
    },
    SetHot {
        video_id: VideoId,
        heat: Heat,
        window: TimeWindow,
    },
}

/// The answer to a change. A repeated request gets the same one again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    UploadOpened(Upload),
    VideoCommitted(VideoId),
    /// The upload is unknown or has expired.
    NoSuchUpload,
    VideoDeleted(VideoId),
    NoSuchVideo,
    /// The epoch of the new map.
    ClusterMapUpdated(Epoch),
    /// The change was based on another map than the current one, which has this epoch.
    WrongEpoch(Epoch),
    ProcessingStarted,
    /// Each of the jobs that was still waiting.
    JobsRenewed,
    LeaseGranted(LeaseToken),
    /// The job has left the queue or has two leases, or the new lease would be over already.
    LeaseRefused,
    JobCompleted,
    JobRequeued,
    /// The job was given up and has left the queue.
    JobFailed,
    /// The token is not, or no longer, a live one of this job.
    LeaseOver,
    /// The output does not fit the job, or the plan has too many jobs. The lease goes on.
    OutputRefused,
    /// The video may have been as hot or cool before.
    HeatSet,
    /// Another decision about the video, for this window or a later one, came first.
    OutdatedWindow,
    /// As many videos are hot as can be.
    HotListFull,
    /// The leader's clock is too far behind the window. It wrote no entry, so the same request can
    /// still count later.
    WindowAhead,
    /// Even if there was nothing to take out.
    EventsMarked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Upload {
    pub id: UploadId,
    pub deadline: Timestamp,
}

/// Any file, not only a video. Its kind says which.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Video {
    pub id: VideoId,
    pub title: String,
    /// The file's own name, as the client sent it.
    pub name: String,
    /// What the client declared. The kind says what the file is.
    pub media_type: String,
    pub kind: FileKind,
    pub created_at: Timestamp,
    pub original: Object,
    /// Only whoever has its key may delete the video. `None` if the client sent no key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<OwnerHash>,
}

impl AsRef<Object> for Video {
    fn as_ref(&self) -> &Object {
        &self.original
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("chunk {0} is not stored here")]
    NotFound(ChunkId),
    #[error("the data does not match chunk {0}")]
    WrongHash(ChunkId),
    #[error("no room is left for chunks")]
    Full,
    /// Worth repeating, with the same request ID. A change may have happened all the same.
    #[error("the store cannot answer right now")]
    Unavailable(#[source] Box<dyn Error + Send + Sync>),
    #[error("the store failed")]
    Failed(#[source] Box<dyn Error + Send + Sync>),
}
