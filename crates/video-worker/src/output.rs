//! Stores the files that a tool has made as chunks.

use std::{io, iter, path::Path, sync::Arc, time::Duration};

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use video_env::{Disk, Env, JobLost};
use video_types::{
    ChunkId, Chunks, Encoded, MAX_CHUNK_SIZE, MAX_CHUNKS, Reply, Segment, StoreError,
};

use crate::EncodedFiles;

/// Each of them is in memory.
const FILES_AT_ONCE: usize = 4;
const ATTEMPTS: usize = 10;
const PAUSE: Duration = Duration::from_secs(1);
/// How often all files are sent if the nodes lose some of them again.
const ROUNDS: usize = 3;

#[derive(Debug, thiserror::Error)]
pub(crate) enum NotStored {
    #[error("cannot read what the tool has made")]
    File(#[from] io::Error),
    #[error("a segment has {0} bytes, which is more than a chunk can have")]
    TooLarge(u64),
    #[error("cannot store what the tool has made")]
    Chunk(#[from] StoreError),
    #[error("the nodes do not keep what the tool has made")]
    Vanished,
    #[error(transparent)]
    JobLost(#[from] JobLost),
}

pub(crate) struct Output {
    env: Env,
    chunks: Arc<dyn Chunks>,
}

/// A file that has become a chunk.
#[derive(Clone, Copy)]
struct Stored {
    id: ChunkId,
    size: u32,
}

impl Output {
    pub(crate) fn new(env: Env, chunks: Arc<dyn Chunks>) -> Self {
        Self { env, chunks }
    }

    /// Returns once two nodes have confirmed each chunk. No sweep takes it for a day after that,
    /// which is longer than the lease of a job lasts.
    pub(crate) async fn store(&self, files: &EncodedFiles) -> Result<Encoded, NotStored> {
        for _ in 0..ROUNDS {
            let init = self.put(&files.init).await?;
            let puts = files.segments.iter().map(|segment| self.put(&segment.path));
            let segments = stream::iter(puts).buffered(FILES_AT_ONCE);
            let segments: Vec<_> = segments.try_collect().await?;
            let all: Vec<_> = iter::once(init).chain(segments.iter().copied()).collect();
            if self.are_safe(&all).await? {
                let segments = files.segments.iter().zip(segments);
                let segments = segments.map(|(file, stored)| Segment {
                    chunk: stored.id,
                    size: stored.size,
                    duration_micros: file.duration_micros,
                });
                return Ok(Encoded {
                    init: init.id,
                    codec: files.codec.clone(),
                    segments: segments.collect(),
                });
            }
        }
        Err(NotStored::Vanished)
    }

    async fn put(&self, file: &Path) -> Result<Stored, NotStored> {
        let (disk, file) = (Arc::clone(&self.env.disk), file.to_owned());
        let reading = self.env.blocking(move || read(&*disk, &file));
        let (stored, data) = reading.await??;
        let put = || self.chunks.put(stored.id, data.clone());
        self.try_again(put).await?;
        Ok(stored)
    }

    async fn are_safe(&self, stored: &[Stored]) -> Result<bool, NotStored> {
        for stored in stored.chunks(MAX_CHUNKS) {
            let ids: Vec<_> = stored.iter().map(|stored| stored.id).collect();
            let confirm = || self.chunks.confirm(ids.clone());
            let sizes = self.try_again(confirm).await?;
            let expected = stored.iter().map(|stored| Some(stored.size));
            if !sizes.into_iter().eq(expected) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn try_again<'a, T>(&self, work: impl Fn() -> Reply<'a, T>) -> Result<T, StoreError> {
        for _ in 1..ATTEMPTS {
            match work().await {
                Err(StoreError::Unavailable(_)) => self.env.clock.sleep(PAUSE).await,
                result => return result,
            }
        }
        work().await
    }
}

fn read(disk: &dyn Disk, file: &Path) -> Result<(Stored, Bytes), NotStored> {
    let file = disk.open(file)?;
    let length = file.size()?;
    let size = u32::try_from(length).ok();
    let size = size.filter(|size| *size <= MAX_CHUNK_SIZE);
    let size = size.ok_or(NotStored::TooLarge(length))?;
    let mut data = vec![0; size as usize];
    file.read_at(0, &mut data)?;
    let id = ChunkId::of(&data);
    Ok((Stored { id, size }, data.into()))
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use tempfile::TempDir;
    use video_types::{ChunkCopy, Homes};

    use super::*;
    use crate::{SegmentFile, ffmpeg::with_causes};

    /// Loses everything that was sent before the first few confirmations.
    #[derive(Default)]
    struct Forgetful {
        chunks: Mutex<BTreeMap<ChunkId, u32>>,
        losses_left: AtomicUsize,
    }

    impl Chunks for Forgetful {
        fn put(&self, id: ChunkId, data: Bytes) -> Reply<'_, ()> {
            assert_eq!(ChunkId::of(&data), id);
            self.chunks.lock().unwrap().insert(id, data.len() as u32);
            Box::pin(async { Ok(()) })
        }

        fn get(&self, id: ChunkId, _: Homes) -> Reply<'_, ChunkCopy> {
            Box::pin(async move { Err(StoreError::NotFound(id)) })
        }

        fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
            let mut chunks = self.chunks.lock().unwrap();
            let left = self.losses_left.load(Ordering::Relaxed);
            if left > 0 {
                self.losses_left.store(left - 1, Ordering::Relaxed);
                chunks.clear();
            }
            let sizes = ids.iter().map(|id| chunks.get(id).copied()).collect();
            Box::pin(async move { Ok(sizes) })
        }
    }

    fn files(folder: &TempDir, segments: &[&[u8]]) -> EncodedFiles {
        let disk = Env::real().disk;
        let write = |name: String, data: &[u8]| {
            let path = folder.path().join(name);
            disk.create_new(&path).unwrap().write_at(0, data).unwrap();
            path
        };
        let segments = segments
            .iter()
            .enumerate()
            .map(|(number, data)| SegmentFile {
                path: write(format!("{number}.m4s"), data),
                duration_micros: number as u32,
            });
        EncodedFiles {
            segments: segments.collect(),
            init: write("init.mp4".into(), b"init"),
            codec: "codec".into(),
        }
    }

    async fn store(losses: usize, segments: &[&[u8]]) -> Result<Encoded, NotStored> {
        let folder = tempfile::tempdir().unwrap();
        let chunks = Forgetful {
            losses_left: losses.into(),
            ..Forgetful::default()
        };
        let output = Output::new(Env::real(), Arc::new(chunks));
        output.store(&files(&folder, segments)).await
    }

    #[tokio::test]
    async fn chunks_that_the_nodes_lost_are_sent_again() {
        let names = ["0", "one", "2", "three", "4", "5"];
        for losses in 0..ROUNDS {
            let encoded = store(losses, &names.map(str::as_bytes)).await.unwrap();
            assert_eq!(encoded.init, ChunkId::of(b"init"));
            let segments = names.iter().enumerate().map(|(number, name)| Segment {
                chunk: ChunkId::of(name.as_bytes()),
                size: name.len() as u32,
                duration_micros: number as u32,
            });
            assert_eq!(encoded.segments, segments.collect::<Vec<_>>());
        }
        let given_up = store(ROUNDS, &[b"0"]).await;
        assert!(matches!(given_up, Err(NotStored::Vanished)));
    }

    #[tokio::test]
    async fn a_segment_that_does_not_fit_into_a_chunk_is_refused() {
        let segment = vec![0; MAX_CHUNK_SIZE as usize + 1];
        let refused = store(0, &[&segment]).await.unwrap_err();
        assert!(matches!(refused, NotStored::TooLarge(_)));
        assert!(store(0, &[&segment[1..]]).await.is_ok());
    }

    #[test]
    fn a_reason_names_the_causes() {
        let error = NotStored::Chunk(StoreError::Unavailable("no node answers".into()));
        assert_eq!(
            with_causes(&error).as_str(),
            "cannot store what the tool has made: the store cannot answer right now: no node answers"
        );
    }
}
