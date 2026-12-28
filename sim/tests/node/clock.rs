use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::time::Instant;
use video_env::{Clock, Env};
use video_types::Timestamp;

/// A clock that somebody can set ahead. Its timer stays right.
pub struct SettableClock {
    right: Arc<dyn Clock>,
    seconds_ahead: AtomicU64,
}

impl SettableClock {
    pub fn install(env: &mut Env) -> Arc<Self> {
        let clock = Arc::new(Self {
            right: Arc::clone(&env.clock),
            seconds_ahead: AtomicU64::new(0),
        });
        env.clock = Arc::clone(&clock) as Arc<_>;
        clock
    }

    pub fn advance(&self, time: Duration) {
        self.seconds_ahead
            .fetch_add(time.as_secs(), Ordering::Relaxed);
    }
}

impl Clock for SettableClock {
    fn now(&self) -> Timestamp {
        let ahead = Duration::from_secs(self.seconds_ahead.load(Ordering::Relaxed));
        self.right.now().saturating_add(ahead)
    }

    fn instant(&self) -> Instant {
        self.right.instant()
    }
}
