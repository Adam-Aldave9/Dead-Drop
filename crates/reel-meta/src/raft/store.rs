use std::{
    io,
    ops::{Bound, RangeFrom, RangeToInclusive},
    path::Path,
};

use bytes::Bytes;
use openraft::{LogState, entry::RaftEntry};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};
use reel_env::{Env, JobLost};
use reel_types::InstanceId;
use serde::{Serialize, de::DeserializeOwned};

use super::{LogEntry, LogId, Snapshot, SnapshotMeta, TypeConfig, Vote};
use crate::backend;

const ENTRIES: TableDefinition<u64, &[u8]> = TableDefinition::new("entries");
const RECORDS: TableDefinition<&str, &[u8]> = TableDefinition::new("records");

const INSTANCE_ID: &str = "instance ID";
const VOTE: &str = "vote";
const COMMITTED: &str = "committed";
const PURGED: &str = "purged";
const SNAPSHOT_META: &str = "snapshot meta";
const SNAPSHOT: &str = "snapshot";

#[derive(Debug, thiserror::Error)]
pub enum RaftStorageError {
    #[error("the Raft database failed")]
    Database(#[source] redb::Error),
    #[error("the {record} in the Raft database cannot be read")]
    Unreadable {
        record: String,
        source: serde_json::Error,
    },
    #[error("the {record} is missing from the Raft database")]
    Missing { record: String },
    #[error("the Raft database stopped in the middle of a job")]
    JobLost(#[from] JobLost),
}

macro_rules! from_redb {
    ($($error:ident)*) => {
        $(impl From<redb::$error> for RaftStorageError {
            fn from(error: redb::$error) -> Self {
                Self::Database(error.into())
            }
        })*
    };
}

from_redb!(CommitError Error StorageError TableError TransactionError);

/// The database `raft.redb`. Every call blocks, and a change is durable once it returns.
pub(super) struct Store {
    database: Database,
}

impl Store {
    pub(super) fn open(env: &Env, folder: &Path) -> Result<(Self, InstanceId), RaftStorageError> {
        let database = backend::open(&*env.disk, folder, "raft.redb", |transaction| {
            transaction.open_table(ENTRIES)?;
            let id = InstanceId::from_bytes(env.random_bytes());
            let mut records = transaction.open_table(RECORDS)?;
            records.insert(INSTANCE_ID, encode(&id)?.as_slice())?;
            Ok(())
        })?;
        let store = Self { database };
        let id = store.record(INSTANCE_ID)?;
        let id = id.ok_or_else(|| RaftStorageError::Missing {
            record: INSTANCE_ID.into(),
        })?;
        Ok((store, id))
    }

    pub(super) fn vote(&self) -> Result<Option<Vote>, RaftStorageError> {
        self.record(VOTE)
    }

    pub(super) fn save_vote(&self, vote: &Vote) -> Result<(), RaftStorageError> {
        self.set_record(VOTE, vote)
    }

    pub(super) fn committed(&self) -> Result<Option<LogId>, RaftStorageError> {
        Ok(self.record::<Option<LogId>>(COMMITTED)?.flatten())
    }

    pub(super) fn save_committed(&self, committed: Option<LogId>) -> Result<(), RaftStorageError> {
        self.set_record(COMMITTED, &committed)
    }

    pub(super) fn log_state(&self) -> Result<LogState<TypeConfig>, RaftStorageError> {
        let transaction = self.database.begin_read()?;
        let last_purged_log_id = record(&transaction.open_table(RECORDS)?, PURGED)?;
        let last = match transaction.open_table(ENTRIES)?.last()? {
            Some((index, entry)) => Some(decode_entry(index.value(), entry.value())?.log_id()),
            None => None,
        };
        Ok(LogState {
            last_purged_log_id,
            last_log_id: last.or(last_purged_log_id),
        })
    }

    pub(super) fn entries(
        &self,
        range: (Bound<u64>, Bound<u64>),
    ) -> Result<Vec<LogEntry>, RaftStorageError> {
        let table = self.database.begin_read()?.open_table(ENTRIES)?;
        let mut entries = Vec::new();
        let mut next = None;
        for row in table.range(range)? {
            let (index, entry) = row?;
            let index = index.value();
            if let Some(missing) = next.filter(|next| *next != index) {
                return Err(RaftStorageError::Missing {
                    record: entry_name(missing),
                });
            }
            next = index.checked_add(1);
            entries.push(decode_entry(index, entry.value())?);
        }
        Ok(entries)
    }

    pub(super) fn append(&self, entries: &[LogEntry]) -> Result<(), RaftStorageError> {
        self.write(|transaction| insert(transaction, entries))
    }

    #[cfg(feature = "sim")]
    pub(super) fn append_unsynced(&self, entries: &[LogEntry]) -> Result<(), RaftStorageError> {
        let mut transaction = self.database.begin_write()?;
        transaction
            .set_durability(redb::Durability::None)
            .map_err(redb::Error::from)?;
        insert(&transaction, entries)?;
        Ok(transaction.commit()?)
    }

    pub(super) fn truncate(&self, removed: RangeFrom<u64>) -> Result<(), RaftStorageError> {
        self.write(|transaction| {
            let mut entries = transaction.open_table(ENTRIES)?;
            Ok(entries.retain_in(removed, |_, _| false)?)
        })
    }

    pub(super) fn purge(&self, last: &LogId) -> Result<(), RaftStorageError> {
        let removed: RangeToInclusive<u64> = ..=last.index();
        self.write(|transaction| {
            let mut records = transaction.open_table(RECORDS)?;
            records.insert(PURGED, encode(last)?.as_slice())?;
            let mut entries = transaction.open_table(ENTRIES)?;
            Ok(entries.retain_in(removed, |_, _| false)?)
        })
    }

    pub(super) fn snapshot(&self) -> Result<Option<Snapshot>, RaftStorageError> {
        let records = self.database.begin_read()?.open_table(RECORDS)?;
        let Some(meta) = record(&records, SNAPSHOT_META)? else {
            return Ok(None);
        };
        let data = records
            .get(SNAPSHOT)?
            .ok_or_else(|| RaftStorageError::Missing {
                record: SNAPSHOT.into(),
            })?;
        Ok(Some(Snapshot {
            meta,
            snapshot: Bytes::copy_from_slice(data.value()),
        }))
    }

    /// Does nothing if the stored snapshot covers as much. A slow build can end after a newer
    /// snapshot was installed, and the entries between the two may be gone by then.
    pub(super) fn save_snapshot(
        &self,
        meta: &SnapshotMeta,
        data: &[u8],
    ) -> Result<(), RaftStorageError> {
        self.write(|transaction| {
            let mut records = transaction.open_table(RECORDS)?;
            let stored: Option<SnapshotMeta> = record(&records, SNAPSHOT_META)?;
            if stored.is_some_and(|stored| stored.last_log_id >= meta.last_log_id) {
                return Ok(());
            }
            records.insert(SNAPSHOT_META, encode(meta)?.as_slice())?;
            records.insert(SNAPSHOT, data)?;
            Ok(())
        })
    }

    fn record<T: DeserializeOwned>(&self, name: &str) -> Result<Option<T>, RaftStorageError> {
        record(&self.database.begin_read()?.open_table(RECORDS)?, name)
    }

    fn set_record(&self, name: &str, value: &impl Serialize) -> Result<(), RaftStorageError> {
        self.write(|transaction| {
            let mut records = transaction.open_table(RECORDS)?;
            records.insert(name, encode(value)?.as_slice())?;
            Ok(())
        })
    }

    fn write(
        &self,
        change: impl FnOnce(&WriteTransaction) -> Result<(), RaftStorageError>,
    ) -> Result<(), RaftStorageError> {
        let mut transaction = self.database.begin_write()?;
        // Without this, redb takes damage to the last change for an unfinished one and drops it.
        transaction.set_two_phase_commit(true);
        change(&transaction)?;
        Ok(transaction.commit()?)
    }
}

fn insert(transaction: &WriteTransaction, entries: &[LogEntry]) -> Result<(), RaftStorageError> {
    let mut table = transaction.open_table(ENTRIES)?;
    for entry in entries {
        table.insert(entry.index(), encode(entry)?.as_slice())?;
    }
    Ok(())
}

fn record<T: DeserializeOwned>(
    records: &impl ReadableTable<&'static str, &'static [u8]>,
    name: &str,
) -> Result<Option<T>, RaftStorageError> {
    let Some(json) = records.get(name)? else {
        return Ok(None);
    };
    decode(json.value(), || name.into()).map(Some)
}

fn decode_entry(index: u64, json: &[u8]) -> Result<LogEntry, RaftStorageError> {
    decode(json, || entry_name(index))
}

fn entry_name(index: u64) -> String {
    format!("log entry {index}")
}

pub(super) fn decode<T: DeserializeOwned>(
    json: &[u8],
    name: impl FnOnce() -> String,
) -> Result<T, RaftStorageError> {
    serde_json::from_slice(json).map_err(|source| RaftStorageError::Unreadable {
        record: name(),
        source,
    })
}

pub(super) fn encode(value: &impl Serialize) -> Result<Vec<u8>, redb::Error> {
    Ok(serde_json::to_vec(value).map_err(io::Error::from)?)
}
