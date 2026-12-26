use reel_types::{
    Change, Command, CommandSet, Job, ObjectId, Outcome, RequestId, Timestamp, UploadId, VideoId,
};

use super::{RaftMetadata, RaftMetadataError};

impl RaftMetadata {
    /// Adds what a client must not choose: the deadline, the first job and any new IDs.
    pub(super) async fn propose(
        &self,
        request_id: RequestId,
        change: Change,
    ) -> Result<Outcome, RaftMetadataError> {
        match change {
            Change::OpenUpload => {
                let open = |now: Timestamp| Command::OpenUpload {
                    upload_id: UploadId::from_bytes(self.env.random_bytes()),
                    deadline: now.saturating_add(self.upload_lifetime),
                };
                self.write(request_id, open).await
            }
            Change::CommitVideo {
                upload_id,
                title,
                media_type,
                object,
            } => {
                let commit = |_| Command::CommitVideo {
                    upload_id,
                    video_id: VideoId::from_bytes(self.env.random_bytes()),
                    title,
                    media_type,
                    first_job: self
                        .all_know(CommandSet::JOBS)
                        .then(|| Job::first(object.id(), self.tool.clone())),
                    object,
                };
                self.write(request_id, commit).await
            }
            Change::DeleteVideo { video_id } => {
                let delete = |_| Command::DeleteVideo { video_id };
                self.write(request_id, delete).await
            }
            Change::StartProcessing { video_id } => match self.video(video_id).await? {
                Some(video) => self.start_processing(request_id, video.original.id()).await,
                None => Ok(Outcome::NoSuchVideo),
            },
            Change::SetHot {
                video_id,
                heat,
                window,
            } => {
                // Only the leader's map says for sure what the others know.
                self.leading_term()?;
                if !self.all_know(CommandSet::HOT_VIDEOS) {
                    return Err(RaftMetadataError::OldNode);
                }
                let set = |_| Command::SetHot {
                    video_id,
                    heat,
                    window,
                };
                self.write(request_id, set).await
            }
        }
    }

    pub(super) async fn start_processing(
        &self,
        request_id: RequestId,
        original: ObjectId,
    ) -> Result<Outcome, RaftMetadataError> {
        // Only the leader's map says for sure what the others know.
        self.leading_term()?;
        if !self.all_know(CommandSet::JOBS) {
            return Err(RaftMetadataError::OldNode);
        }
        let start = |_| Command::StartProcessing {
            original,
            first_job: Job::first(original, self.tool.clone()),
        };
        self.write(request_id, start).await
    }
}
