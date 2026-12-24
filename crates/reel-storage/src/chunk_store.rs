use std::{
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};

use bytes::Bytes;
use reel_env::{DirEntry, EntryKind};
use reel_types::{ChunkId, Chunks, Counters, MAX_CHUNK_SIZE, Reply, StoreError};
use tracing::{error, info, warn};

use crate::{DataDir, OpenError, data_dir::ensure_folder, index::Index};

const FOLDERS: usize = 256;

/// One file per chunk, in the folder named by the first byte of its hash.
#[derive(Clone)]
pub struct ChunkStore {
    files: Arc<Files>,
}

struct Files {
    data_dir: DataDir,
    index: Mutex<Index>,
    /// Held while a chunk in the folder is written or deleted.
    folders: [Mutex<()>; FOLDERS],
    reads: AtomicU64,
}

#[derive(Debug, thiserror::Error)]
#[error("{0} bytes are too many for one chunk")]
struct TooLarge(usize);

impl ChunkStore {
    /// `capacity` is the most bytes of chunks to keep. It must leave room on the disk
    /// for metadata.
    pub async fn open(data_dir: DataDir, capacity: u64) -> Result<Self, OpenError> {
        let env = data_dir.env.clone();
        let files = env
            .blocking(move || Files::open(data_dir, capacity))
            .await??;
        Ok(Self {
            files: Arc::new(files),
        })
    }

    pub async fn delete(&self, id: ChunkId) -> Result<(), StoreError> {
        self.run(move |files| files.delete(id)).await
    }

    pub fn counters(&self) -> Counters {
        let index = self.files.index();
        Counters {
            chunks: index.len() as u64,
            bytes: index.stored(),
            reads: self.files.reads.load(Ordering::Relaxed),
        }
    }

    async fn run<T: Send + 'static>(
        &self,
        job: impl FnOnce(&Files) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let files = Arc::clone(&self.files);
        self.files
            .data_dir
            .env
            .blocking(move || job(&files))
            .await
            .map_err(|lost| StoreError::Failed(lost.into()))?
    }
}

impl Chunks for ChunkStore {
    fn put(&self, id: ChunkId, data: Bytes) -> Reply<'_, ()> {
        Box::pin(self.run(move |files| files.put(id, &data)))
    }

    fn get(&self, id: ChunkId) -> Reply<'_, Bytes> {
        Box::pin(self.run(move |files| {
            let data = files.get(id)?;
            files.reads.fetch_add(1, Ordering::Relaxed);
            Ok(data)
        }))
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        Box::pin(async move {
            let index = self.files.index();
            Ok(ids.into_iter().map(|id| index.size(id)).collect())
        })
    }
}

impl Files {
    fn open(data_dir: DataDir, capacity: u64) -> io::Result<Self> {
        let disk = &data_dir.env.disk;
        let chunks = data_dir.chunks();
        let folders: Vec<_> = (0..=u8::MAX)
            .map(|first_byte| chunks.join(format!("{first_byte:02x}")))
            .collect();
        for folder in &folders {
            ensure_folder(disk.as_ref(), folder)?;
        }

        // A node that was killed may have renamed a chunk without syncing its folder.
        // Until that is done, a power cut could still take the chunk away.
        disk.sync_dir(&chunks)?;
        for folder in &folders {
            disk.sync_dir(folder)?;
        }

        let mut index = Index::new(capacity);
        for folder in &folders {
            for entry in disk.read_dir(folder)? {
                match chunk_file(&chunks, &entry) {
                    Some((id, size)) => index.insert(id, size),
                    None => warn!(path = %entry.path.display(), "ignoring what is not a chunk"),
                }
            }
        }
        info!(
            chunks = index.len(),
            bytes = index.stored(),
            capacity,
            "opened the chunk store"
        );
        Ok(Self {
            data_dir,
            index: Mutex::new(index),
            folders: [const { Mutex::new(()) }; FOLDERS],
            reads: AtomicU64::new(0),
        })
    }

    fn put(&self, id: ChunkId, data: &[u8]) -> Result<(), StoreError> {
        let size = chunk_size(data.len() as u64)
            .ok_or_else(|| StoreError::Failed(TooLarge(data.len()).into()))?;
        if ChunkId::of(data) != id {
            return Err(StoreError::WrongHash(id));
        }

        let _folder = self.lock_folder(id);
        if self.index().size(id).is_some() {
            match self.load(id) {
                Ok(Some(_)) => return Ok(()),
                Ok(None) => self.forget_damaged(id),
                Err(error) => warn!(chunk = %id, %error, "replacing a chunk that cannot be read"),
            }
        }
        if !self.index().begin_write(id, size) {
            return Err(StoreError::Full);
        }
        let written = self.write(id, data);
        let mut index = self.index();
        index.end_write(size);
        written.map_err(store_error)?;
        index.insert(id, size);
        Ok(())
    }

    fn write(&self, id: ChunkId, data: &[u8]) -> io::Result<()> {
        let path = chunk_path(&self.data_dir.chunks(), id);
        self.data_dir.replace(&path, data)?;
        path.parent()
            .map_or(Ok(()), |folder| self.data_dir.env.disk.sync_dir(folder))
    }

    fn get(&self, id: ChunkId) -> Result<Bytes, StoreError> {
        if self.index().size(id).is_none() {
            return Err(StoreError::NotFound(id));
        }
        if let Some(data) = self.load(id).map_err(store_error)? {
            return Ok(data);
        }
        // Another request may have replaced or deleted the copy since, so look again.
        let _folder = self.lock_folder(id);
        if let Some(data) = self.load(id).map_err(store_error)? {
            return Ok(data);
        }
        self.forget_damaged(id);
        Err(StoreError::NotFound(id))
    }

    /// Returns `None` if the file is missing or damaged.
    fn load(&self, id: ChunkId) -> io::Result<Option<Bytes>> {
        let path = chunk_path(&self.data_dir.chunks(), id);
        let file = match self.data_dir.env.disk.open(&path) {
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            file => file?,
        };
        let Some(size) = chunk_size(file.size()?) else {
            return Ok(None);
        };
        let mut data = vec![0; size as usize];
        file.read_at(0, &mut data)?;
        Ok((ChunkId::of(&data) == id).then(|| data.into()))
    }

    fn delete(&self, id: ChunkId) -> Result<(), StoreError> {
        let _folder = self.lock_folder(id);
        self.index().remove(id);
        let path = chunk_path(&self.data_dir.chunks(), id);
        // No sync: after a power cut the chunk may be back, but it is still whole.
        match self.data_dir.env.disk.remove_file(&path) {
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            removed => removed.map_err(store_error),
        }
    }

    /// The caller holds the folder's lock, so no good copy can have just arrived.
    fn forget_damaged(&self, id: ChunkId) {
        let mut index = self.index();
        if index.size(id).is_some() {
            error!(chunk = %id, "a stored chunk is missing or damaged");
            index.remove(id);
        }
    }

    fn index(&self) -> MutexGuard<'_, Index> {
        self.index.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lock_folder(&self, id: ChunkId) -> MutexGuard<'_, ()> {
        let [first_byte, ..] = *id.as_bytes();
        self.folders[usize::from(first_byte)]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

fn chunk_path(chunks: &Path, id: ChunkId) -> PathBuf {
    let name = id.to_string();
    chunks.join(&name[..2]).join(name)
}

fn chunk_file(chunks: &Path, entry: &DirEntry) -> Option<(ChunkId, u32)> {
    let EntryKind::File { size } = entry.kind else {
        return None;
    };
    let id = entry.path.file_name()?.to_str()?.parse().ok()?;
    (chunk_path(chunks, id) == entry.path).then_some((id, chunk_size(size)?))
}

/// Returns `None` if a chunk cannot have that many bytes.
fn chunk_size(bytes: u64) -> Option<u32> {
    u32::try_from(bytes)
        .ok()
        .filter(|size| *size <= MAX_CHUNK_SIZE)
}

fn store_error(error: io::Error) -> StoreError {
    match error.kind() {
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded => StoreError::Full,
        _ => StoreError::Failed(error.into()),
    }
}
