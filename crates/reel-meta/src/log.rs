use std::{io, path::Path};

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use reel_env::{Disk, JobLost};
use reel_types::Entry;

use crate::backend;

const ENTRIES: TableDefinition<u64, &[u8]> = TableDefinition::new("entries");

#[derive(Debug, thiserror::Error)]
pub enum LogError {
    #[error("the metadata log failed")]
    Database(#[from] redb::Error),
    #[error("entry {index} of the metadata log cannot be read")]
    Unreadable {
        index: u64,
        source: serde_json::Error,
    },
    #[error("the metadata log stopped after an earlier error")]
    Stopped,
    #[error("the metadata log stopped in the middle of a job")]
    JobLost(#[from] JobLost),
}

/// The list of entries in `meta.redb`. Every call blocks.
pub(crate) struct Log {
    database: Database,
}

impl Log {
    pub(crate) fn open(disk: &dyn Disk, folder: &Path) -> Result<Self, redb::Error> {
        let database = backend::open(disk, folder, "meta.redb", |transaction| {
            transaction.open_table(ENTRIES)?;
            Ok(())
        })?;
        Ok(Self { database })
    }

    pub(crate) fn replay(&self, mut apply: impl FnMut(Entry)) -> Result<(), LogError> {
        let entries = self.database.begin_read().map_err(redb::Error::from)?;
        let entries = entries.open_table(ENTRIES).map_err(redb::Error::from)?;
        for row in entries.range(..).map_err(redb::Error::from)? {
            let (index, entry) = row.map_err(redb::Error::from)?;
            let entry =
                serde_json::from_slice(entry.value()).map_err(|source| LogError::Unreadable {
                    index: index.value(),
                    source,
                })?;
            apply(entry);
        }
        Ok(())
    }

    /// The entry is durable once this returns. After an error it may or may not be.
    pub(crate) fn append(&self, entry: &Entry) -> Result<(), redb::Error> {
        let entry = serde_json::to_vec(entry).map_err(io::Error::from)?;
        let mut transaction = self.database.begin_write()?;
        // Without this, redb takes a damaged last entry for an unfinished one and drops it.
        transaction.set_two_phase_commit(true);
        {
            let mut entries = transaction.open_table(ENTRIES)?;
            let next = entries.last()?.map_or(0, |(index, _)| index.value() + 1);
            entries.insert(next, entry.as_slice())?;
        }
        transaction.commit()?;
        Ok(())
    }
}
