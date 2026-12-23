use std::{
    io::{self, ErrorKind},
    path::Path,
};

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use reel_env::{Disk, File, JobLost};
use reel_types::Entry;

use crate::backend::Backend;

const ENTRIES: TableDefinition<u64, &[u8]> = TableDefinition::new("entries");

/// The log is read once, at start, so there is little to gain from redb's default of 1 GiB.
const CACHE_SIZE: usize = 16 * 1024 * 1024;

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
        let path = folder.join("meta.redb");
        match disk.open(&path) {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {
                create(disk, &folder.join("meta.redb.new"), &path)?;
            }
            Err(error) => return Err(error.into()),
        }
        // Also needed for a file that exists: a kill may have come between its rename and this.
        disk.sync_dir(folder)?;
        let database = open_database(disk.open_or_create(&path)?)?;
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

/// redb cannot open a file that it was still creating when the node died, so `path` only
/// ever names a finished one.
fn create(disk: &dyn Disk, unfinished: &Path, path: &Path) -> Result<(), redb::Error> {
    let file = disk.open_or_create(unfinished)?;
    file.set_len(0)?;
    let database = open_database(file)?;
    let transaction = database.begin_write()?;
    transaction.open_table(ENTRIES)?;
    transaction.commit()?;
    database.close()?;
    disk.rename(unfinished, path)?;
    Ok(())
}

fn open_database(file: Box<dyn File>) -> Result<Database, redb::DatabaseError> {
    Database::builder()
        .set_cache_size(CACHE_SIZE)
        // Without this, redb may panic on a damaged file.
        .set_check_integrity_on_open(true)
        .create_with_backend(Backend(file))
}
