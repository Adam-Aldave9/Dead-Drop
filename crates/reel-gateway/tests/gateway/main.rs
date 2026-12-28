//! Sends requests to a gateway in memory.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

mod analytics;
mod library;
mod ports;
mod reports;
mod segments;
