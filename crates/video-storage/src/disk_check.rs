//! Finds copies that the disk has damaged before anybody needs them, and moves them out of the way.

use std::{error::Error, io, path::Path, time::Duration};

use tracing::{info, warn};
use video_env::Env;
use video_types::{ChunkId, StoreError};

use crate::{ChunkStore, DataDir};

/// The most that the check reads each second, so that a full node keeps its disk for playback. It
/// then needs more than its period for one pass.
const BYTES_PER_SECOND: u64 = 20_000_000;
/// A node with few chunks checks them more often than it has to, and soon notices new ones.
const LONGEST_PAUSE: Duration = Duration::from_secs(60 * 60);
/// A disk that was only busy or out of memory has recovered by then.
const SECOND_TRY_AFTER: Duration = Duration::from_secs(60);
/// Damaged files do not count towards the capacity, so they must not fill the disk.
const MOST_BAD_FILES: usize = 64;

/// Reads every stored chunk again, one after another. A damaged one is then missing, so the next
/// round of [`Repair`](crate::Repair) fetches it.
pub struct DiskCheck {
    pub env: Env,
    pub store: ChunkStore,
    /// The time for one pass over all chunks.
    pub period: Duration,
}

impl DiskCheck {
    pub const WEEK: Duration = Duration::from_secs(7 * 24 * 60 * 60);

    /// It can be dropped at any time.
    pub async fn keep_checking(&self) -> ! {
        #[cfg(feature = "sim")]
        if self.store.mistake() == Some(crate::Mistake::SkipDiskCheck) {
            std::future::pending::<()>().await;
        }
        // A node that restarts often would never get to its last chunks from a fixed start.
        let mut last = ChunkId::from_bytes(self.env.random_bytes());
        let mut checked = 0_u64;
        let mut size = 0;
        loop {
            self.env.clock.sleep(self.pause(size)).await;
            size = 0;
            let Some(next) = self.store.next_after(last) else {
                continue;
            };
            if next <= last {
                info!(checked, "the disk check begins again with the first chunk");
                checked = 0;
            }
            last = next;
            checked += 1;
            match self.store.check(next).await {
                Ok(bytes) => size = bytes,
                // It was damaged, or somebody has deleted it.
                Err(StoreError::NotFound(_)) => {}
                Err(error) => {
                    let error = &error as &dyn Error;
                    warn!(chunk = %next, error, "the disk check cannot read a chunk");
                    self.env.clock.sleep(SECOND_TRY_AFTER).await;
                    self.try_again(next).await;
                }
            }
        }
    }

    async fn try_again(&self, id: ChunkId) {
        if let Err(error) = self.store.forget_unreadable(id).await {
            let error = &error as &dyn Error;
            warn!(chunk = %id, error, "the disk check cannot look at a chunk again");
        }
    }

    /// The time from one chunk to the next, if the last one had this many bytes.
    fn pause(&self, size: usize) -> Duration {
        let chunks = u32::try_from(self.store.counters().chunks).unwrap_or(u32::MAX);
        let share = self.period / chunks.max(1);
        share.min(LONGEST_PAUSE).max(time_for(size))
    }
}

fn time_for(bytes: usize) -> Duration {
    Duration::from_micros((bytes as u64).saturating_mul(1_000_000) / BYTES_PER_SECOND)
}

/// Moves a damaged chunk to `bad/`, because part of it may still be of use. The caller holds the
/// lock of its folder.
pub(crate) fn set_aside(data_dir: &DataDir, chunk: &Path) -> io::Result<()> {
    let (disk, bad) = (&data_dir.env.disk, data_dir.bad());
    let (Some(folder), Some(name)) = (chunk.parent(), chunk.file_name()) else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    if disk.read_dir(&bad)?.len() >= MOST_BAD_FILES {
        return Err(io::Error::other("there are too many damaged files already"));
    }
    match disk.rename(chunk, &bad.join(name)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        renamed => renamed?,
    }
    // In this order, a power cut can leave the file in both folders, but never in neither.
    disk.sync_dir(&bad)?;
    disk.sync_dir(folder)
}
