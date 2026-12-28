use std::{
    collections::{BTreeMap, VecDeque},
    error::Error,
    io,
    ops::RangeTo,
    path::Path,
};

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};
use serde::{Serialize, de::DeserializeOwned};
use video_env::{Disk, database};
use video_types::{Partition, Topic, Totals, VideoId};

use crate::{
    CountChanges, Counts, Thresholds, Timeline, TimelineChanges, partition::Viewing,
    viewers::Viewers,
};

const FILE: &str = "analytics.redb";
const DAMAGED: &str = "analytics.redb.damaged";

/// By topic and partition.
const PLACES: TableDefinition<(&str, u64), &[u8]> = TableDefinition::new("places");
/// By partition and video.
const VIEWERS: TableDefinition<(u64, &[u8; 16]), &[u8]> = TableDefinition::new("viewers");
/// By video and segment.
const PLAYS: TableDefinition<(&[u8; 16], u32), u64> = TableDefinition::new("plays");
/// By video.
const TOTALS: TableDefinition<&[u8; 16], &[u8]> = TableDefinition::new("totals");
/// By the number of the event.
const TIMELINE: TableDefinition<(u64, u32), &[u8]> = TableDefinition::new("timeline");

/// A file from before views were counted has only the others.
const TABLES_WITHOUT_TOTALS: usize = 4;

const TIMELINE_PLACE: (&str, u64) = (Topic::ClusterEvents.name(), 0);

#[derive(Debug, thiserror::Error)]
pub enum FileError {
    #[error("the file with the counts failed")]
    Database(#[source] redb::Error),
    #[error("a row in the file with the counts cannot be read")]
    Row(#[source] serde_json::Error),
}

macro_rules! from_redb {
    ($($error:ty)*) => {
        $(impl From<$error> for FileError {
            fn from(error: $error) -> Self {
                Self::Database(error.into())
            }
        })*
    };
}

from_redb!(redb::CommitError redb::Error redb::StorageError redb::TableError redb::TransactionError io::Error);

impl FileError {
    fn is_damage(&self) -> bool {
        match self {
            // redb says so if it does not even recognize the file, or if the end is missing.
            Self::Database(redb::Error::Io(error)) => matches!(
                error.kind(),
                io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof
            ),
            Self::Database(error) => matches!(
                error,
                redb::Error::Corrupted(_)
                    | redb::Error::UpgradeRequired(_)
                    | redb::Error::TableTypeMismatch(_)
                    | redb::Error::TableDoesNotExist(_)
            ),
            Self::Row(_) => true,
        }
    }
}

/// The file `analytics.redb`. Every call blocks, and a change is durable once it returns.
pub struct Store {
    database: Database,
}

/// All that a file knows.
pub struct Saved {
    partitions: BTreeMap<Partition, Viewing>,
    pub timeline: Timeline,
}

impl Saved {
    /// The counts of the partitions that the log has. It may have had others before.
    pub fn counts(
        &mut self,
        thresholds: Thresholds,
        partitions: impl IntoIterator<Item = Partition>,
    ) -> Counts {
        let mut known = |partition| self.partitions.remove(&partition).unwrap_or_default();
        let partitions = partitions.into_iter();
        let partitions = partitions.map(|partition| (partition, known(partition)));
        Counts::restore(thresholds, partitions.collect())
    }
}

impl Store {
    /// A damaged file is set aside, because the log still has the latest events.
    pub fn open(disk: &dyn Disk, folder: &Path) -> Result<(Self, Saved), FileError> {
        match Self::open_file(disk, folder) {
            Err(error) if error.is_damage() => {
                let error = &error as &dyn Error;
                tracing::error!(error, "the counts are damaged, so they start again");
                disk.rename(&folder.join(FILE), &folder.join(DAMAGED))?;
                disk.sync_dir(folder)?;
                Self::open_file(disk, folder)
            }
            result => result,
        }
    }

    fn open_file(disk: &dyn Disk, folder: &Path) -> Result<(Self, Saved), FileError> {
        let database = database::open(disk, folder, FILE, |transaction| {
            transaction.open_table(PLACES)?;
            transaction.open_table(VIEWERS)?;
            transaction.open_table(PLAYS)?;
            transaction.open_table(TIMELINE)?;
            transaction.open_table(TOTALS)?;
            Ok(())
        })?;
        let store = Self { database };
        store.add_totals()?;
        let saved = store.read()?;
        Ok((store, saved))
    }

    fn add_totals(&self) -> Result<(), FileError> {
        if self.database.begin_read()?.list_tables()?.count() == TABLES_WITHOUT_TOTALS {
            let transaction = self.database.begin_write()?;
            transaction.open_table(TOTALS)?;
            transaction.commit()?;
        }
        Ok(())
    }

    pub fn read(&self) -> Result<Saved, FileError> {
        let transaction = self.database.begin_read()?;
        let places = transaction.open_table(PLACES)?;
        // Only shows that it is there. Its rows are read when somebody asks for them.
        transaction.open_table(TOTALS)?;

        let mut videos: BTreeMap<_, BTreeMap<_, Viewers>> = BTreeMap::new();
        for row in transaction.open_table(VIEWERS)?.iter()? {
            let (key, viewers) = row?;
            let (partition, video) = key.value();
            let videos = videos.entry(partition).or_default();
            videos.insert(VideoId::from_bytes(*video), decode(viewers.value())?);
        }
        let mut partitions = BTreeMap::new();
        let playback = Topic::PlaybackEvents.name();
        for row in places.range((playback, 0)..=(playback, u64::MAX))? {
            let (key, place) = row?;
            let (_, partition) = key.value();
            let videos = videos.remove(&partition).unwrap_or_default();
            let viewing = Viewing::restore(decode(place.value())?, videos);
            partitions.insert(Partition::new(partition), viewing);
        }

        let mut events = VecDeque::new();
        for row in transaction.open_table(TIMELINE)?.iter()? {
            let (_, event) = row?;
            events.push_back(decode(event.value())?);
        }
        let next = places.get(TIMELINE_PLACE)?;
        let next = next.map(|next| decode(next.value())).transpose()?;
        let timeline = Timeline::restore(next.unwrap_or_default(), events);
        Ok(Saved {
            partitions,
            timeline,
        })
    }

    /// Saves all of it or nothing. After an error, only the file knows which, so open it again and
    /// go on from there.
    pub fn save(
        &self,
        counts: &CountChanges,
        timeline: Option<&TimelineChanges>,
    ) -> Result<(), FileError> {
        let transaction = self.database.begin_write()?;
        save_counts(&transaction, counts)?;
        if let Some(timeline) = timeline {
            save_timeline(&transaction, timeline)?;
        }
        Ok(transaction.commit()?)
    }

    /// The totals, and how often each segment was played. One that is missing was never played. A
    /// crash takes back none of this, because what is not saved yet is not in it.
    pub fn stats(&self, video: VideoId) -> Result<(Totals, BTreeMap<u32, u64>), FileError> {
        let transaction = self.database.begin_read()?;
        let totals = totals(&transaction.open_table(TOTALS)?, video)?;
        let plays = transaction.open_table(PLAYS)?;
        let video = video.as_bytes();
        let mut all = BTreeMap::new();
        for row in plays.range((video, 0)..=(video, u32::MAX))? {
            let (key, count) = row?;
            let (_, segment) = key.value();
            all.insert(segment, count.value());
        }
        Ok((totals, all))
    }
}

fn totals(
    table: &impl ReadableTable<&'static [u8; 16], &'static [u8]>,
    video: VideoId,
) -> Result<Totals, FileError> {
    let row = table.get(video.as_bytes())?;
    let row = row.map(|row| decode(row.value())).transpose()?;
    Ok(row.unwrap_or_default())
}

fn save_counts(transaction: &WriteTransaction, changes: &CountChanges) -> Result<(), FileError> {
    let mut places = transaction.open_table(PLACES)?;
    for (partition, place) in &changes.places {
        let key = (Topic::PlaybackEvents.name(), partition.get());
        places.insert(key, encode(place)?.as_slice())?;
    }
    let mut viewers = transaction.open_table(VIEWERS)?;
    for (partition, video, row) in &changes.viewers {
        let key = (partition.get(), video.as_bytes());
        match row {
            Some(row) => drop(viewers.insert(key, encode(row)?.as_slice())?),
            None => drop(viewers.remove(key)?),
        }
    }
    let mut plays = transaction.open_table(PLAYS)?;
    for ((video, segment), more) in &changes.plays {
        let key = (video.as_bytes(), *segment);
        let before = plays.get(key)?.map_or(0, |count| count.value());
        plays.insert(key, before.saturating_add(*more))?;
    }
    let mut table = transaction.open_table(TOTALS)?;
    for (video, more) in &changes.totals {
        let mut sum = totals(&table, *video)?;
        sum.add(*more);
        table.insert(video.as_bytes(), encode(&sum)?.as_slice())?;
    }
    Ok(())
}

fn save_timeline(
    transaction: &WriteTransaction,
    changes: &TimelineChanges,
) -> Result<(), FileError> {
    let mut places = transaction.open_table(PLACES)?;
    places.insert(TIMELINE_PLACE, encode(&changes.next)?.as_slice())?;
    let mut events = transaction.open_table(TIMELINE)?;
    if changes.starts_again {
        events.retain(|_, _| false)?;
    }
    for event in &changes.added {
        let key = (event.number.position.get(), event.number.place);
        events.insert(key, encode(event)?.as_slice())?;
    }
    if let Some(oldest) = changes.oldest {
        let gone: RangeTo<_> = ..(oldest.position.get(), oldest.place);
        events.retain_in(gone, |_, _| false)?;
    }
    Ok(())
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, FileError> {
    Ok(serde_json::to_vec(value).map_err(io::Error::from)?)
}

fn decode<T: DeserializeOwned>(json: &[u8]) -> Result<T, FileError> {
    serde_json::from_slice(json).map_err(FileError::Row)
}
