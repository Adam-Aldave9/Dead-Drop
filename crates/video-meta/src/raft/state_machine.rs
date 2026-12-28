use std::{
    io,
    sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

use bytes::Bytes;
use futures_util::{Stream, TryStreamExt};
use openraft::{
    EntryPayload, OptionalSend, RaftSnapshotBuilder,
    storage::{EntryResponder, RaftStateMachine},
    type_config::alias::StoredMembershipOf,
};
#[cfg(feature = "sim")]
use video_types::ToolVersion;
use video_types::{LogPosition, Outcome};

#[cfg(feature = "sim")]
use super::mistake::Applied as History;
use super::{
    LogEntry, LogId, Snapshot, SnapshotMeta, StoreHandle, TypeConfig,
    store::{decode, encode},
};
use crate::{State, apply};

/// The state in memory. Only its snapshots are on disk.
#[derive(Clone)]
pub struct StateMachine {
    pub(super) disk: StoreHandle,
    applied: Arc<RwLock<Applied>>,
    #[cfg(feature = "sim")]
    pub(super) history: Option<History>,
    #[cfg(feature = "sim")]
    pub(super) tool: ToolVersion,
}

#[derive(Clone, Default)]
struct Applied {
    /// The last entry and membership that went into the state.
    meta: SnapshotMeta,
    state: State,
}

impl Applied {
    fn position(&self) -> LogPosition {
        let last = self.meta.last_log_id.as_ref();
        LogPosition::new(last.map_or(0, LogId::index))
    }

    fn apply(&mut self, entry: LogEntry) -> Option<Outcome> {
        let log_id = Some(entry.log_id);
        self.meta.last_log_id = log_id;
        let position = self.position();
        match entry.payload {
            EntryPayload::Blank => None,
            EntryPayload::Normal(entry) => Some(apply(&mut self.state, position, entry)),
            EntryPayload::Membership(members) => {
                self.meta.last_membership = StoredMembershipOf::<TypeConfig>::new(log_id, members);
                None
            }
        }
    }
}

impl StateMachine {
    pub(super) fn new(disk: StoreHandle) -> Self {
        Self {
            disk,
            applied: Arc::default(),
            #[cfg(feature = "sim")]
            history: None,
            #[cfg(feature = "sim")]
            tool: ToolVersion::current(),
        }
    }

    /// Entries wait while `read` runs, so keep it short.
    pub fn read<T>(&self, read: impl FnOnce(&State) -> T) -> T {
        read(&self.applied().state)
    }

    /// Everything up to here is in the state.
    pub(super) fn position(&self) -> LogPosition {
        self.applied().position()
    }

    /// Returns the entry as it is in the log, too.
    #[cfg(feature = "sim")]
    fn plant_mistake(&self, mut entry: LogEntry) -> (LogEntry, LogEntry) {
        let written = entry.clone();
        if let Some(mistake) = self.disk.mistake
            && let EntryPayload::Normal(entry) = &mut entry.payload
        {
            mistake.plant(&mut self.applied_mut().state, entry, &self.tool);
        }
        (entry, written)
    }

    #[cfg(feature = "sim")]
    fn note(&self, written: LogEntry, outcome: Option<&Outcome>) {
        if let Some(history) = &self.history
            && let EntryPayload::Normal(entry) = written.payload
            && let Some(outcome) = outcome
        {
            let position = LogPosition::new(written.log_id.index());
            let mut history = history.lock().unwrap_or_else(PoisonError::into_inner);
            history.push((position, entry, outcome.clone()));
        }
    }

    fn applied(&self) -> RwLockReadGuard<'_, Applied> {
        self.applied.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn applied_mut(&self) -> RwLockWriteGuard<'_, Applied> {
        self.applied.write().unwrap_or_else(PoisonError::into_inner)
    }
}

impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotData = Bytes;
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogId>, StoredMembershipOf<TypeConfig>)> {
        let meta = self.applied().meta.clone();
        Ok((meta.last_log_id, meta.last_membership))
    }

    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            #[cfg(feature = "sim")]
            let (entry, written) = self.plant_mistake(entry);
            let outcome = self.applied_mut().apply(entry);
            #[cfg(feature = "sim")]
            self.note(written, outcome.as_ref());
            if let Some(responder) = responder {
                responder.send(outcome);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> SnapshotBuilder {
        SnapshotBuilder {
            disk: self.disk.clone(),
            applied: Arc::new(self.applied().clone()),
        }
    }

    async fn install_snapshot(&mut self, meta: &SnapshotMeta, snapshot: Bytes) -> io::Result<()> {
        let meta = meta.clone();
        let install = self.disk.run(move |store| {
            let state = decode(&snapshot, || "snapshot".into())?;
            store.save_snapshot(&meta, &snapshot)?;
            Ok(Applied { meta, state })
        });
        let applied = install.await?;
        *self.applied_mut() = applied;
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<Snapshot>> {
        self.disk.run(|store| store.snapshot()).await
    }
}

/// Holds the state of one moment, so entries can be applied while it writes.
pub struct SnapshotBuilder {
    disk: StoreHandle,
    applied: Arc<Applied>,
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    type SnapshotData = Bytes;

    async fn build_snapshot(&mut self) -> io::Result<Snapshot> {
        let applied = Arc::clone(&self.applied);
        let build = self.disk.run(move |store| {
            let snapshot = Bytes::from(encode(&applied.state)?);
            store.save_snapshot(&applied.meta, &snapshot)?;
            let meta = applied.meta.clone();
            Ok(Snapshot { meta, snapshot })
        });
        build.await
    }
}
