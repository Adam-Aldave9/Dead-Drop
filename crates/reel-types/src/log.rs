use std::fmt;

use serde::{Deserialize, Serialize};

use crate::{Epoch, Node, NodeId, Object, RequestId, Timestamp, UploadId, VideoId};

/// One line of the metadata log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub request_id: RequestId,
    /// The only clock that applying an entry may use.
    pub proposed_at: Timestamp,
    pub command: Command,
}

/// For openraft's own log lines, so it stays short.
impl fmt::Display for Entry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "request {}", self.request_id)
    }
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
    DeleteVideo {
        video_id: VideoId,
    },
    UpdateClusterMap {
        /// The map that the change was based on. With any other, nothing changes.
        epoch: Epoch,
        change: MapChange,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MapChange {
    /// Adds the node, or replaces what the map says about it.
    SetNode { node_id: NodeId, node: Node },
}
