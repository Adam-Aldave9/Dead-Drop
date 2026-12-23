use std::time::Duration;

use reel_env::Env;
use reel_types::{Change, Command, Entry, RequestId, Timestamp, UploadId, VideoId};

/// Garbage collection relies on this. Never change it without checking its other two limits.
const UPLOAD_LIFETIME: Duration = Duration::from_secs(12 * 60 * 60);

/// Adds what a client must not choose: the time, the deadline and any new IDs. `applied` is the
/// time that the state has reached.
pub(crate) fn entry(env: &Env, applied: Timestamp, request_id: RequestId, change: Change) -> Entry {
    // A clock that was set back must not shorten the life of a new upload.
    let now = env.clock.now().max(applied);
    let command = match change {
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
    };
    Entry {
        request_id,
        proposed_at: now,
        command,
    }
}
