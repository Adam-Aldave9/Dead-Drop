//! Sends requests to a gateway in memory.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

mod analytics;
mod downloads;
mod kinds;
mod library;
mod limits;
mod ports;
mod reports;
mod segments;
