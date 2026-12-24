use std::{collections::BTreeMap, sync::Arc, time::Duration};

use reel_types::{
    ClusterMap, Command, Entry, Epoch, LogPosition, MapChange, Outcome, RequestId, Timestamp,
    Upload, UploadId, Video, VideoId,
};
use serde::{Deserialize, Serialize};

const REQUEST_MEMORY: Duration = Duration::from_secs(12 * 60 * 60);

/// Everything that the log has decided so far. Snapshots store it as JSON.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    /// The latest time in any entry, so a slow clock cannot turn time back.
    now: Timestamp,
    uploads: BTreeMap<UploadId, UploadState>,
    videos: BTreeMap<VideoId, Arc<Video>>,
    answers: BTreeMap<RequestId, Answer>,
    cluster_map: ClusterMap,
    /// The last commit or delete. Snapshots from before milestone 3 do not have it.
    #[serde(default)]
    last_video_change: LogPosition,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct UploadState {
    deadline: Timestamp,
    video: Option<VideoId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Answer {
    outcome: Outcome,
    kept_until: Timestamp,
}

/// Gives the same result on every node, so it uses nothing but its arguments. `position` is that of
/// the entry.
pub fn apply(state: &mut State, position: LogPosition, entry: Entry) -> Outcome {
    state.advance(entry.proposed_at);
    if let Some(answer) = state.answers.get(&entry.request_id) {
        return answer.outcome.clone();
    }
    let outcome = match entry.command {
        Command::OpenUpload {
            upload_id,
            deadline,
        } => state.open_upload(upload_id, deadline),
        Command::CommitVideo {
            upload_id,
            video_id,
            title,
            media_type,
            object,
        } => {
            let video = Video {
                id: video_id,
                title,
                media_type,
                created_at: state.now,
                original: object,
            };
            state.commit_video(position, upload_id, video)
        }
        Command::DeleteVideo { video_id } => state.delete_video(position, video_id),
        Command::UpdateClusterMap { epoch, change } => state.update_cluster_map(epoch, change),
    };
    let answer = Answer {
        outcome: outcome.clone(),
        kept_until: state.now.saturating_add(REQUEST_MEMORY),
    };
    state.answers.insert(entry.request_id, answer);
    outcome
}

impl State {
    pub fn now(&self) -> Timestamp {
        self.now
    }

    pub fn video(&self, id: VideoId) -> Option<Arc<Video>> {
        self.videos.get(&id).cloned()
    }

    pub fn videos(&self) -> Vec<Arc<Video>> {
        self.videos.values().cloned().collect()
    }

    /// `now` is the reader's own clock, because no entry may have arrived for a while.
    pub fn upload(&self, id: UploadId, now: Timestamp) -> Option<Upload> {
        let deadline = self.uploads.get(&id)?.deadline;
        (deadline > now.max(self.now)).then_some(Upload { id, deadline })
    }

    pub fn cluster_map(&self) -> &ClusterMap {
        &self.cluster_map
    }

    pub fn last_video_change(&self) -> LogPosition {
        self.last_video_change
    }

    #[cfg(feature = "sim")]
    pub(crate) fn forget_answer(&mut self, request_id: RequestId) {
        self.answers.remove(&request_id);
    }

    fn advance(&mut self, proposed_at: Timestamp) {
        let now = self.now.max(proposed_at);
        self.now = now;
        self.uploads.retain(|_, upload| upload.deadline > now);
        self.answers.retain(|_, answer| answer.kept_until >= now);
    }

    fn open_upload(&mut self, id: UploadId, deadline: Timestamp) -> Outcome {
        if deadline > self.now {
            let upload = UploadState {
                deadline,
                video: None,
            };
            self.uploads.insert(id, upload);
        }
        Outcome::UploadOpened(Upload { id, deadline })
    }

    fn commit_video(
        &mut self,
        position: LogPosition,
        upload_id: UploadId,
        video: Video,
    ) -> Outcome {
        let Some(upload) = self.uploads.get_mut(&upload_id) else {
            return Outcome::NoSuchUpload;
        };
        if let Some(committed) = upload.video {
            return Outcome::VideoCommitted(committed);
        }
        let id = video.id;
        upload.video = Some(id);
        self.videos.insert(id, Arc::new(video));
        self.last_video_change = position;
        Outcome::VideoCommitted(id)
    }

    /// The upload still remembers the video, so repeating its commit does not bring it back.
    fn delete_video(&mut self, position: LogPosition, id: VideoId) -> Outcome {
        match self.videos.remove(&id) {
            Some(_) => {
                self.last_video_change = position;
                Outcome::VideoDeleted(id)
            }
            None => Outcome::NoSuchVideo,
        }
    }

    fn update_cluster_map(&mut self, based_on: Epoch, change: MapChange) -> Outcome {
        let map = &mut self.cluster_map;
        if based_on != map.epoch {
            return Outcome::WrongEpoch(map.epoch);
        }
        match change {
            MapChange::SetNode { node_id, node } => map.nodes.insert(node_id, node),
        };
        map.epoch = map.epoch.next();
        Outcome::ClusterMapUpdated(map.epoch)
    }
}
