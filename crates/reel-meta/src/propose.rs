use std::time::Duration;

use reel_env::Env;
use reel_types::{Change, Command, Timestamp, UploadId, VideoId};

/// Garbage collection relies on this. Never change it without checking its other two limits.
const UPLOAD_LIFETIME: Duration = Duration::from_secs(12 * 60 * 60);

/// Adds what a client must not choose: the deadline and any new IDs. `now` must not be before the
/// time that the state has reached, or a clock that was set back would shorten the life of an
/// upload.
pub(crate) fn command(env: &Env, now: Timestamp, change: Change) -> Command {
    match change {
        Change::OpenUpload => Command::OpenUpload {
            upload_id: UploadId::from_bytes(env.random_bytes()),
            deadline: now.saturating_add(UPLOAD_LIFETIME),
        },
        Change::CommitVideo {
            upload_id,
            title,
            media_type,
            object,
        } => Command::CommitVideo {
            upload_id,
            video_id: VideoId::from_bytes(env.random_bytes()),
            title,
            media_type,
            object,
        },
        Change::DeleteVideo { video_id } => Command::DeleteVideo { video_id },
    }
}
