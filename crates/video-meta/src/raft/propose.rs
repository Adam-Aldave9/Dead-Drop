use std::time::Duration;

use tracing::warn;
use video_types::{
    Change, Command, CommandSet, FileKind, Job, ObjectId, Outcome, RequestId, TimeWindow,
    Timestamp, UploadId, VideoId,
};

use super::{RaftMetadata, RaftMetadataError};

/// A decision for a later window than this would block all others about the video until then.
const MOST_AHEAD: Duration = Duration::from_mins(5);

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
                name,
                media_type,
                kind,
                object,
                owner,
            } => {
                self.check_all_know_files()?;
                let commit = |_| Command::CommitVideo {
                    upload_id,
                    video_id: VideoId::from_bytes(self.env.random_bytes()),
                    title,
                    name,
                    media_type,
                    kind,
                    first_job: self.first_job(kind, object.id()),
                    object,
                    owner,
                };
                self.write(request_id, commit).await
            }
            Change::DeleteVideo { video_id } => {
                let delete = |_| Command::DeleteVideo { video_id };
                self.write(request_id, delete).await
            }
            Change::StartProcessing { video_id } => {
                let Some(file) = self.video(video_id).await? else {
                    return Ok(Outcome::NoSuchVideo);
                };
                let original = file.original.id();
                let Some(first_job) = self.first_job(file.kind, original) else {
                    return Ok(Outcome::NoSuchVideo);
                };
                self.check_all_know_files()?;
                let start = |_| Command::StartProcessing {
                    original,
                    first_job,
                };
                self.write(request_id, start).await
            }
            Change::SetHot {
                video_id,
                heat,
                window,
            } => {
                self.check_all_know_files()?;
                if is_too_far_ahead(window, self.confirmed_time().await?) {
                    warn!(video = %video_id, %window, "refused a decision from the future");
                    return Ok(Outcome::WindowAhead);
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

    fn first_job(&self, kind: FileKind, original: ObjectId) -> Option<Job> {
        #[cfg(feature = "sim")]
        if self.state.disk.mistake == Some(super::Mistake::JobForEveryFile) {
            return Some(Job::new(
                original,
                self.tool.clone(),
                video_types::Task::Probe,
            ));
        }
        Job::first(kind, original, self.tool.clone())
    }

    /// An older node would skip a new field without an error, and end up with another state.
    fn check_all_know_files(&self) -> Result<(), RaftMetadataError> {
        // Only the leader's map says for sure what the others know.
        self.leading_term()?;
        if self.all_know(CommandSet::FILES) {
            Ok(())
        } else {
            Err(RaftMetadataError::OldNode)
        }
    }
}

fn is_too_far_ahead(window: TimeWindow, now: Timestamp) -> bool {
    window > TimeWindow::of(now.saturating_add(MOST_AHEAD))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_window_may_begin_five_minutes_from_now_and_no_later() {
        let starts = 1_800_000_300_000;
        let window = TimeWindow::of(Timestamp::from_millis(starts));
        for (now, expected) in [
            (starts - 300_001, true),
            (starts - 300_000, false),
            (starts, false),
            (starts + 86_400_000, false),
        ] {
            let now = Timestamp::from_millis(now);
            assert_eq!(is_too_far_ahead(window, now), expected, "{now:?}");
        }
    }
}
