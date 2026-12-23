//! Video manifests and the rules for changing them.

mod backend;
mod local;
mod log;
mod propose;
mod raft;
mod state;

pub use local::LocalMetadata;
pub use log::LogError;
#[cfg(feature = "sim")]
pub use raft::Mistake;
pub use raft::{
    GroupMetadata, LastCheckIn, LogStore, Member, Profile, RaftMetadata, RaftMetadataError,
    RaftSettings, RaftStorage, RaftStorageError, StateMachine, TypeConfig,
};
pub use state::{State, apply};
