//! Plays videos from a small server in memory. Time is simulated, so minutes pass at once.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

mod load;
mod site;
mod watch;
