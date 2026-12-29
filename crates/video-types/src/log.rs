use std::{collections::BTreeMap, fmt};

use serde::{Deserialize, Serialize};

use crate::{
    ClusterId, Epoch, EventNumber, FileKind, Heat, Job, JobId, JobOutput, LeaseToken, Node, NodeId,
    Object, ObjectId, OwnerHash, RequestId, TimeWindow, Timestamp, ToolVersion, UploadId, VideoId,
    WorkerId,
};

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
        name: String,
        media_type: String,
        /// Decided by a gateway. Applying the entry only copies it.
        kind: FileKind,
        object: Object,
        /// Only used if the original is new.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        first_job: Option<Job>,
        /// `None` if the client sent no key.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        owner: Option<OwnerHash>,
    },
    DeleteVideo {
        video_id: VideoId,
    },
    /// Answers with the token.
    GrantLease {
        job_id: JobId,
        worker: WorkerId,
        /// Even a worker that is still busy cannot report anything after this.
        deadline: Timestamp,
    },
    CompleteJob {
        job_id: JobId,
        token: LeaseToken,
        output: JobOutput,
        /// Those of the plan, if the output is one.
        next_jobs: Vec<Job>,
    },
    /// Ends a lease without a result.
    RequeueJob {
        job_id: JobId,
        token: LeaseToken,
        reason: RequeueReason,
        /// When the next attempt may start.
        not_before: Timestamp,
    },
    /// Creates the record of an original that has none, or sends its failed jobs back to the queue.
    StartProcessing {
        original: ObjectId,
        first_job: Job,
    },
    /// Gives jobs that wait for older tools to these ones. Skips those that have a lease or are gone.
    RenewJobs {
        tool: ToolVersion,
        /// The new ID of each job.
        jobs: BTreeMap<JobId, JobId>,
    },
    UpdateClusterMap {
        /// The map that the change was based on. With any other, nothing changes.
        epoch: Epoch,
        change: MapChange,
    },
    SetHot {
        video_id: VideoId,
        heat: Heat,
        /// When this was decided. The first decision for the latest window counts.
        window: TimeWindow,
    },
    /// Takes published events out of the outbox. The first one also turns the outbox on.
    MarkPublished {
        /// Chosen at random for the first one. All others repeat it.
        cluster: ClusterId,
        /// The last event that has been published. Before the first one, it is the default.
        through: EventNumber,
    },
}

/// A job is given up after too many failures or too many lost workers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequeueReason {
    /// With what the tool said.
    Failed(String),
    /// The worker was silent for too long.
    Lost,
    /// The worker is shutting down. This does not count.
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MapChange {
    /// Adds the node, or replaces what the map says about it.
    SetNode { node_id: NodeId, node: Node },
}
