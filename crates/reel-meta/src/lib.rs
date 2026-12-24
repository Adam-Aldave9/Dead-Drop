//! Video manifests and the rules for changing them.

mod backend;
mod propose;
mod raft;
mod state;

#[cfg(feature = "sim")]
pub use raft::Mistake;
pub use raft::{
    GroupMetadata, LogStore, Member, Profile, RaftMetadata, RaftMetadataError, RaftSettings,
    RaftStorage, RaftStorageError, StateMachine, TypeConfig,
};
pub use state::{State, apply};
