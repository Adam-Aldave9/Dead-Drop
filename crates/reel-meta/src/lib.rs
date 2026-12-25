//! Video manifests and the rules for changing them.

mod backend;
mod raft;
mod state;

pub use raft::{
    GroupMetadata, InvalidLimits, LogStore, Member, Profile, RaftMetadata, RaftMetadataError,
    RaftSettings, RaftStorage, RaftStorageError, RemoteGroup, SilenceLimits, StateMachine,
    TypeConfig,
};
#[cfg(feature = "sim")]
pub use raft::{Members, Mistake};
pub use state::{JobState, Lease, QueuedJob, State, apply};
