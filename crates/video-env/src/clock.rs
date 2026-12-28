use std::time::{Duration, SystemTime};

use tokio::time::Instant;
use video_types::Timestamp;

use crate::BoxFuture;

pub trait Clock: Send + Sync {
    /// The time of day. It can jump, so measure durations with `instant`.
    fn now(&self) -> Timestamp;

    fn instant(&self) -> Instant;

    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("timed out")]
pub struct TimedOut;

pub(crate) struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default().into()
    }

    fn instant(&self) -> Instant {
        Instant::now()
    }
}
