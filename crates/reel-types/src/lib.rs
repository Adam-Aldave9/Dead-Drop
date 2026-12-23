//! IDs, records and commands shared by the other Reel crates.

pub mod api;
mod id;
mod log;
mod object;
mod store;
mod time;

pub use id::{ChunkId, InvalidId, ObjectId, RequestId, UploadId, VideoId};
pub use log::{Command, Entry};
pub use object::{ChunkSlice, InvalidObject, MAX_CHUNK_SIZE, MAX_CHUNKS, Object, OutOfBounds};
pub use store::{Change, Chunks, Metadata, Outcome, Reply, StoreError, Upload, Video};
pub use time::Timestamp;
