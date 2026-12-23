use std::{fmt::Debug, io, ops::RangeBounds};

use openraft::{
    LogState, OptionalSend, RaftLogReader,
    storage::{IOFlushed, RaftLogStorage},
};

#[cfg(feature = "sim")]
use super::Mistake;
use super::{LogEntry, LogId, StoreHandle, TypeConfig, Vote};

/// The log and the vote. openraft waits for each write before it asks for the next one, so
/// they reach the disk in that order.
#[derive(Clone)]
pub struct LogStore {
    pub(super) disk: StoreHandle,
}

impl LogStore {
    pub(super) fn new(disk: StoreHandle) -> Self {
        Self { disk }
    }
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: R,
    ) -> io::Result<Vec<LogEntry>> {
        let range = (range.start_bound().cloned(), range.end_bound().cloned());
        self.disk.run(move |store| store.entries(range)).await
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        self.disk.run(|store| store.vote()).await
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        self.disk.run(|store| store.log_state()).await
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        #[cfg(feature = "sim")]
        if self.disk.mistake == Some(Mistake::ForgetVote) {
            return Ok(());
        }
        let vote = *vote;
        self.disk.run(move |store| store.save_vote(&vote)).await
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> io::Result<()> {
        self.disk
            .run(move |store| store.save_committed(committed))
            .await
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        self.disk.run(|store| store.committed()).await
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = LogEntry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        #[cfg(feature = "sim")]
        if self.disk.mistake == Some(Mistake::AcknowledgeUnsynced) {
            self.disk
                .run(move |store| store.append_unsynced(&entries))
                .await?;
            callback.io_completed(Ok(()));
            return Ok(());
        }
        self.disk.run(move |store| store.append(&entries)).await?;
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> io::Result<()> {
        let first = last.map_or(0, |last| last.index().saturating_add(1));
        self.disk.run(move |store| store.truncate(first..)).await
    }

    async fn purge(&mut self, last: LogId) -> io::Result<()> {
        self.disk.run(move |store| store.purge(&last)).await
    }
}
