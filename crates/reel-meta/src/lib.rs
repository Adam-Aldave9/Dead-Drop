//! Video manifests and the rules for changing them.

mod backend;
mod local;
mod log;
mod state;

pub use local::LocalMetadata;
pub use log::LogError;
pub use state::{State, apply};
