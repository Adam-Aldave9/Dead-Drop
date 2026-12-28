//! Runs the cluster on a simulated network, disk and clock, where a seed always replays the same
//! run.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "only tests use this crate, and they should fail loudly"
)]

#[cfg(not(tokio_unstable))]
compile_error!(
    "simulations only replay with `--cfg tokio_unstable`. A RUSTFLAGS variable replaces the setting in .cargo/config.toml, so unset it or add the flag there too"
);

pub mod dice;
pub mod runs;
pub mod trace;

use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};

/// Every run starts at the same moment, because turmoil would otherwise use the real time.
const START: Duration = Duration::from_secs(1_800_000_000);

pub fn builder(seed: u64) -> turmoil::Builder {
    let mut builder = turmoil::Builder::new();
    builder.rng_seed(seed).epoch(SystemTime::UNIX_EPOCH + START);
    builder
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CrashKind {
    /// The disk keeps what was not synced.
    Kill,
    /// The disk loses the names that were not synced, and any part of the data.
    PowerCut,
}

/// Writes a duration as whole milliseconds, for saved runs.
pub mod millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(time: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
        (time.as_millis() as u64).serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
        u64::deserialize(deserializer).map(Duration::from_millis)
    }
}
