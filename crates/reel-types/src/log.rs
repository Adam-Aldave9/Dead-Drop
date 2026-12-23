use serde::{Deserialize, Serialize};

use crate::{Object, RequestId, Timestamp, UploadId, VideoId};

/// One line of the metadata log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub request_id: RequestId,
    /// The only clock that applying an entry may use.
    pub proposed_at: Timestamp,
    pub command: Command,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Command {
    OpenUpload {
        upload_id: UploadId,
        deadline: Timestamp,
    },
    CommitVideo {
        upload_id: UploadId,
        video_id: VideoId,
        title: String,
        media_type: String,
        object: Object,
    },
}
