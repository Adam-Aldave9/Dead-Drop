//! The logs that carry events. The events themselves are in `video-types`.

mod error;
mod kafka;
#[cfg(feature = "sim")]
mod memory;

use std::time::Duration;

pub use error::NoClient;
pub use kafka::KafkaLog;
#[cfg(feature = "sim")]
pub use memory::{Faults, MemoryLog};

/// How long an offered event may take before it is dropped.
const TIME_TO_ARRIVE: Duration = Duration::from_secs(60);
/// The same for a published event, and for every other answer that somebody waits for.
const TIME_TO_ANSWER: Duration = Duration::from_secs(10);
/// The most that one read returns.
const MOST_RECORDS: usize = 1_000;
