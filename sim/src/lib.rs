//! Runs Reel on a simulated network, disk and clock, where a seed always replays the same run.

#[cfg(not(tokio_unstable))]
compile_error!(
    "simulations only replay with `--cfg tokio_unstable`. A RUSTFLAGS variable replaces the setting in .cargo/config.toml, so unset it or add the flag there too"
);

use std::time::{Duration, SystemTime};

/// Every run starts at the same moment, because turmoil would otherwise use the real time.
const START: Duration = Duration::from_secs(1_800_000_000);

pub fn builder(seed: u64) -> turmoil::Builder {
    let mut builder = turmoil::Builder::new();
    builder.rng_seed(seed).epoch(SystemTime::UNIX_EPOCH + START);
    builder
}
