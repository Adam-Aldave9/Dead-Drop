use std::{
    sync::{Mutex, PoisonError},
    time::Duration,
};

use tokio::time::Instant;
use video_env::Env;

/// The most that a node fetches for repair each second, and the most that it sends.
const BYTES_PER_SECOND: u64 = 50_000_000;

/// Spreads the chunks of repair over time, so that playback keeps most of the network.
pub(crate) struct Pace {
    env: Env,
    /// When the chunks so far have had their time.
    free_at: Mutex<Option<Instant>>,
}

impl Pace {
    pub(crate) fn new(env: Env) -> Self {
        Self {
            env,
            free_at: Mutex::default(),
        }
    }

    /// Waits for the turn of these bytes. A caller that leaves early does not give its time back.
    pub(crate) async fn wait_for(&self, bytes: usize) {
        let now = self.env.clock.instant();
        let turn = {
            let mut free_at = self.free_at.lock().unwrap_or_else(PoisonError::into_inner);
            let turn = free_at.map_or(now, |free_at| free_at.max(now));
            *free_at = Some(turn + time_for(bytes));
            turn
        };
        if turn > now {
            self.env.clock.sleep(turn - now).await;
        }
    }
}

fn time_for(bytes: usize) -> Duration {
    Duration::from_micros((bytes as u64).saturating_mul(1_000_000) / BYTES_PER_SECOND)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_chunk_takes_its_share_of_a_second() {
        assert_eq!(time_for(50_000_000), Duration::from_secs(1));
        assert_eq!(time_for(4 * 1024 * 1024), Duration::from_micros(83_886));
        assert_eq!(time_for(0), Duration::ZERO);
    }
}
