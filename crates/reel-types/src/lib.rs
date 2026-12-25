//! IDs, records and commands shared by the other Reel crates.

pub mod api;
mod cluster;
mod id;
mod limits;
mod live_list;
mod log;
mod object;
mod processing;
mod store;
mod time;

pub use cluster::{
    CheckIn, CheckInAnswer, ClusterMap, Counters, FailureDomain, Missing, News, Node, NodeState,
};
pub use id::{
    ChunkId, Epoch, InstanceId, InvalidId, JobId, LeaseToken, LogPosition, NodeId, ObjectId,
    RequestId, UploadId, VersionNumber, VideoId,
};
pub use limits::{GarbageLimits, InvalidGarbageLimits};
pub use live_list::LiveList;
pub use log::{Command, Entry, MapChange};
pub use object::{ChunkSlice, InvalidObject, MAX_CHUNK_SIZE, MAX_CHUNKS, Object, OutOfBounds};
pub use processing::{
    Encoded, FFMPEG_VERSION, FailedJob, FrameRate, InvalidQuality, Job, JobOutput, Part, Plan,
    Planned, Processing, Progress, Quality, Rendition, Segment, Task, Timing, ToolVersion, Version,
};
pub use store::{
    Change, Chunks, Cluster, LiveLists, Metadata, NodeChunks, Outcome, Reply, StoreError, Upload,
    Video,
};
pub use time::Timestamp;
