use std::time::Duration;

use reel_env::Env;
use reel_types::{Change, Command, Timestamp, UploadId, VideoId};

/// Adds what a client must not choose: the deadline and any new IDs. `now` must not be before the
/// time that the state has reached, or a clock that was set back would shorten the life of an
/// upload.
pub(crate) fn command(
    env: &Env,
    upload_lifetime: Duration,
    now: Timestamp,
    change: Change,
) -> Command {
    match change {
        Change::OpenUpload => Command::OpenUpload {
            upload_id: UploadId::from_bytes(env.random_bytes()),
            deadline: now.saturating_add(upload_lifetime),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_upload_ends_after_its_lifetime() {
        let hour = Duration::from_secs(60 * 60);
        let now = Timestamp::from_millis(5);
        let opened = command(&Env::real(), hour, now, Change::OpenUpload);
        let Command::OpenUpload { deadline, .. } = opened else {
            panic!("{opened:?}");
        };
        assert_eq!(deadline, now.saturating_add(hour));
    }
}
