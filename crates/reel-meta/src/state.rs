use std::{collections::BTreeMap, sync::Arc, time::Duration};

use reel_types::{
    Command, Entry, Object, Outcome, RequestId, Timestamp, Upload, UploadId, Video, VideoId,
};

const REQUEST_MEMORY: Duration = Duration::from_secs(12 * 60 * 60);

/// Everything that the log has decided so far.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct State {
    /// The latest time in any entry, so a slow clock cannot turn time back.
    now: Timestamp,
    uploads: BTreeMap<UploadId, UploadState>,
    videos: BTreeMap<VideoId, Arc<Video>>,
    answers: BTreeMap<RequestId, Answer>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct UploadState {
    deadline: Timestamp,
    video: Option<VideoId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Answer {
    outcome: Outcome,
    kept_until: Timestamp,
}

/// Gives the same result on every node, so it uses nothing but its arguments.
pub fn apply(state: &mut State, entry: Entry) -> Outcome {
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
        } => state.commit_video(upload_id, video_id, title, media_type, object),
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
        upload_id: UploadId,
        id: VideoId,
        title: String,
        media_type: String,
        original: Object,
    ) -> Outcome {
        let Some(upload) = self.uploads.get_mut(&upload_id) else {
            return Outcome::NoSuchUpload;
        };
        if let Some(committed) = upload.video {
            return Outcome::VideoCommitted(committed);
        }
        upload.video = Some(id);
        let video = Video {
            id,
            title,
            media_type,
            created_at: self.now,
            original,
        };
        self.videos.insert(id, Arc::new(video));
        Outcome::VideoCommitted(id)
    }
}
