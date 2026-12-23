//! JSON bodies of the HTTP API.

use serde::{Deserialize, Serialize};

use crate::{ChunkId, Timestamp, UploadId, Video, VideoId};

/// Answers `POST /v1/uploads`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenedUpload {
    pub id: UploadId,
    pub deadline: Timestamp,
    /// Every part but the last has exactly this many bytes.
    pub part_size: u32,
}

/// Answers `PUT /v1/uploads/{id}/parts/{n}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredPart {
    pub hash: ChunkId,
}

/// Sent to `POST /v1/uploads/{id}/commit`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitUpload {
    pub title: String,
    pub media_type: String,
    pub parts: Vec<ChunkId>,
}

/// Answers a commit with status 409. The client sends these parts and commits again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissingParts {
    pub missing: Vec<ChunkId>,
}

/// Answers a commit and `GET /v1/videos/{id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoInfo {
    pub id: VideoId,
    pub title: String,
    pub media_type: String,
    pub size: u64,
    pub created_at: Timestamp,
}

/// Answers `GET /v1/videos`, newest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoList {
    pub videos: Vec<VideoInfo>,
}

/// Answers every other request that fails.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub error: String,
}

impl From<&Video> for VideoInfo {
    fn from(video: &Video) -> Self {
        Self {
            id: video.id,
            title: video.title.clone(),
            media_type: video.media_type.clone(),
            size: video.original.size(),
            created_at: video.created_at,
        }
    }
}
