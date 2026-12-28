//! The Raft group that keeps the metadata. What it must not forget is in `raft.redb`, and the
//! state that it leads to is in memory.

mod attendance;
mod check_in;
mod clocks;
mod group;
mod group_metadata;
mod hand_over;
mod jobs;
mod leases;
mod live_list;
mod log_store;
mod lost_nodes;
mod metadata;
#[cfg(feature = "sim")]
mod mistake;
mod network;
mod processing;
mod propose;
mod publisher;
mod remote_group;
mod replacement;
mod server;
mod sightings;
mod state_machine;
mod store;
#[cfg(test)]
mod suite;
#[cfg(test)]
mod tests;
mod worker_jobs;

use std::{io, path::PathBuf, sync::Arc};

use bytes::Bytes;
use openraft::{
    impls::TokioRuntime,
    rt::deterministic_rng::DeterministicRng,
    type_config::alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, VoteOf},
};
use serde::{Deserialize, Serialize};
use video_env::Env;
use video_types::{Entry, InstanceId, NodeId, Outcome};

pub use attendance::{InvalidLimits, SilenceLimits};
pub use check_in::Profile;
pub use group_metadata::GroupMetadata;
pub use log_store::LogStore;
pub use metadata::{RaftMetadata, RaftMetadataError, RaftSettings};
#[cfg(feature = "sim")]
pub use mistake::{Applied, Members, Mistake, Watched};
pub use remote_group::RemoteGroup;
pub use state_machine::StateMachine;
pub use store::RaftStorageError;
use store::Store;

openraft::declare_raft_types!(
    /// The types that openraft works with. Only entries with a command have an outcome.
    pub TypeConfig:
        D = Entry,
        R = Option<Outcome>,
        NodeId = InstanceId,
        Node = Member,
        AsyncRuntime = Runtime,
);

/// Draws election timeouts from a seed. openraft panics if it draws or spawns outside of
/// [`DeterministicRng::scope`], so [`RaftMetadata::open`] creates each node inside one.
type Runtime = DeterministicRng<TokioRuntime>;

type LogEntry = EntryOf<TypeConfig>;
type LogId = LogIdOf<TypeConfig>;
type Snapshot = SnapshotOf<TypeConfig, Bytes>;
type SnapshotMeta = SnapshotMetaOf<TypeConfig>;
type Vote = VoteOf<TypeConfig>;

/// What the Raft group knows about an instance besides its ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub node_id: NodeId,
    /// The host and port of its gRPC server.
    pub address: String,
}

pub struct RaftStorage {
    /// Kept in the same file as the vote and the log, so it can never outlive them.
    pub instance_id: InstanceId,
    pub log: LogStore,
    /// Empty until openraft starts and replays the log.
    pub state_machine: StateMachine,
}

impl RaftStorage {
    /// Reads or creates `raft.redb` in `folder`. The caller holds the lock on that folder.
    pub async fn open(env: Env, folder: PathBuf) -> Result<Self, RaftStorageError> {
        let blocking = env.clone();
        let (store, instance_id) = env
            .blocking(move || Store::open(&blocking, &folder))
            .await??;
        let disk = StoreHandle {
            env,
            store: Arc::new(store),
            #[cfg(feature = "sim")]
            mistake: None,
        };
        Ok(Self {
            instance_id,
            log: LogStore::new(disk.clone()),
            state_machine: StateMachine::new(disk),
        })
    }
}

#[derive(Clone)]
struct StoreHandle {
    env: Env,
    store: Arc<Store>,
    #[cfg(feature = "sim")]
    mistake: Option<Mistake>,
}

impl StoreHandle {
    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Store) -> Result<T, RaftStorageError> + Send + 'static,
    ) -> io::Result<T> {
        let store = Arc::clone(&self.store);
        self.env
            .blocking(move || work(&store))
            .await
            .map_err(RaftStorageError::from)
            .flatten()
            .map_err(io::Error::other)
    }
}
