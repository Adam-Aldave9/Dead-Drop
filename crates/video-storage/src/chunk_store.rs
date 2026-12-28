use std::{
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use tracing::{debug, error, info, warn};
use video_env::{DirEntry, EntryKind};
use video_types::{ChunkId, Counters, MAX_CHUNK_SIZE, NodeChunks, Reply, StoreError};

use crate::{
    DataDir, OpenError, ages,
    data_dir::ensure_folder,
    decide::Decision,
    disk_check::set_aside,
    index::{Index, LastUse},
    lacking::Lacking,
};

const FOLDERS: usize = 256;

/// Whether a node deletes the chunks that it no longer needs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Deletion {
    #[default]
    Off,
    /// Only logs what would go.
    Report,
    Delete,
}

/// One file per chunk, in the folder named by the first byte of its hash.
#[derive(Clone)]
pub struct ChunkStore {
    files: Arc<Files>,
}

struct Files {
    data_dir: DataDir,
    deletion: Deletion,
    index: Mutex<Index>,
    /// Held while a chunk in the folder is written or deleted, and while the node says whether it
    /// has one.
    folders: [Mutex<()>; FOLDERS],
    /// Changes only while all folders are locked.
    closed: AtomicBool,
    reads: AtomicU64,
    /// What the last round of repair has left to do.
    lacking: Mutex<Option<Lacking>>,
    #[cfg(feature = "sim")]
    mistake: std::sync::OnceLock<crate::Mistake>,
}

/// Where a chunk comes from.
#[derive(Clone, Copy)]
enum Origin {
    Upload,
    /// A chunk that is not here yet starts with this age.
    Repair {
        unused_for: Duration,
    },
}

#[derive(Debug, thiserror::Error)]
#[error("{0} bytes are too many for one chunk")]
struct TooLarge(usize);

#[derive(Debug, thiserror::Error)]
#[error("the chunk store is closed")]
struct Closed;

impl ChunkStore {
    /// `capacity` is the most bytes of chunks to keep. It must leave room on the disk
    /// for metadata.
    pub async fn open(
        data_dir: DataDir,
        capacity: u64,
        deletion: Deletion,
    ) -> Result<Self, OpenError> {
        let env = data_dir.env.clone();
        let files = env
            .blocking(move || Files::open(data_dir, capacity, deletion))
            .await??;
        Ok(Self {
            files: Arc::new(files),
        })
    }

    /// The node makes this mistake from then on.
    #[cfg(feature = "sim")]
    pub async fn make_mistake(&self, mistake: crate::Mistake) -> Result<(), StoreError> {
        let _ = self.files.mistake.set(mistake);
        if mistake != crate::Mistake::KeepAges {
            return Ok(());
        }
        // The node has just read them.
        self.run(|files| {
            let ages = files.index().ages(files.now());
            ages::save(&files.data_dir, ages).map_err(store_error)
        })
        .await
    }

    #[cfg(feature = "sim")]
    pub(crate) fn mistake(&self) -> Option<crate::Mistake> {
        self.files.mistake.get().copied()
    }

    pub(crate) fn deletion(&self) -> Deletion {
        self.files.deletion
    }

    /// For each chunk in one of the 256 folders, how long no upload has used it.
    pub(crate) fn ages_in(&self, folder: u8) -> Vec<(ChunkId, Duration)> {
        self.files.index().ages_in(folder, self.files.now())
    }

    /// Saves how long no upload has used each chunk, for the next start. From then on the store
    /// takes no writes and answers no questions, because those would change what it has saved.
    pub async fn close(&self) -> Result<(), StoreError> {
        self.run(Files::close).await
    }

    /// Stores a copy from another node. No upload relies on it, so it starts out as unused for this
    /// long. If the chunk is here already, that changes nothing.
    pub async fn put_fetched(
        &self,
        id: ChunkId,
        data: Bytes,
        unused_for: Duration,
    ) -> Result<(), StoreError> {
        self.run(move |files| files.put(id, &data, Origin::Repair { unused_for }))
            .await
    }

    /// How long no upload has used the chunk, or `None` if it is not stored. The time that the
    /// node was off does not count.
    pub fn unused_for(&self, id: ChunkId) -> Option<Duration> {
        self.files.index().age(id, self.files.now())
    }

    /// Deletes the chunk if that is the decision while its folder is locked. `decide` is given the
    /// time for which no upload has used it, and no upload can use it before it is gone.
    ///
    /// Returns whether the chunk had to go. With [`Deletion::Report`] it is still here then.
    pub async fn delete_if(
        &self,
        id: ChunkId,
        decide: impl FnOnce(Option<Duration>) -> Decision + Send + 'static,
    ) -> Result<bool, StoreError> {
        self.run(move |files| files.delete_if(id, decide)).await
    }

    pub(crate) fn next_after(&self, id: ChunkId) -> Option<ChunkId> {
        self.files.index().next_after(id)
    }

    /// Reads the chunk for nobody, and returns its size.
    pub(crate) async fn check(&self, id: ChunkId) -> Result<usize, StoreError> {
        self.run(move |files| files.get(id).map(|data| data.len()))
            .await
    }

    /// If the chunk still cannot be read, it no longer counts as stored. Its file stays, because
    /// nothing proves that it is damaged. The next copy replaces it.
    pub(crate) async fn forget_unreadable(&self, id: ChunkId) -> Result<(), StoreError> {
        self.run(move |files| files.forget_unreadable(id)).await
    }

    pub(crate) fn report_lacking(&self, lacking: Lacking) {
        *lock(&self.files.lacking) = Some(lacking);
    }

    pub fn counters(&self) -> Counters {
        let lacking = lock(&self.files.lacking).clone();
        let index = self.files.index();
        Counters {
            chunks: index.len() as u64,
            bytes: index.stored(),
            reads: self.files.reads.load(Ordering::Relaxed),
            missing: lacking.as_ref().map(|lacking| lacking.missing),
            missing_extra: lacking.map(|lacking| lacking.extra).unwrap_or_default(),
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

impl NodeChunks for ChunkStore {
    fn put(&self, id: ChunkId, data: Bytes) -> Reply<'_, ()> {
        Box::pin(self.run(move |files| files.put(id, &data, Origin::Upload)))
    }

    fn get(&self, id: ChunkId) -> Reply<'_, Bytes> {
        Box::pin(self.run(move |files| {
            let data = files.get(id)?;
            files.reads.fetch_add(1, Ordering::Relaxed);
            Ok(data)
        }))
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        Box::pin(
            self.run(move |files| files.answer(&ids, |index, id| index.mark_used(id, files.now()))),
        )
    }

    fn have(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<bool>> {
        Box::pin(self.run(move |files| files.answer(&ids, |index, id| index.size(id).is_some())))
    }
}

impl Files {
    fn open(data_dir: DataDir, capacity: u64, deletion: Deletion) -> io::Result<Self> {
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

        let mut found = Vec::new();
        for folder in &folders {
            for entry in disk.read_dir(folder)? {
                match chunk_file(&chunks, &entry) {
                    Some(chunk) => found.push(chunk),
                    None => warn!(path = %entry.path.display(), "ignoring what is not a chunk"),
                }
            }
        }

        let bad_files = disk.read_dir(&data_dir.bad())?;
        let damaged = bad_files.iter().filter_map(named_after);

        // Comes last, so that a start that fails before this leaves the ages to the next one.
        let ages = ages::take(&data_dir)?;
        let now = now(&data_dir);
        let mut index = Index::new(capacity);
        for id in damaged {
            index.remember_damaged(id, LastUse::at(now));
        }
        for (id, size) in found {
            // Without a saved age, the chunk counts as just used.
            let age = ages.get(&id).copied().unwrap_or_default();
            index.insert(id, size, LastUse::before(now, age));
        }
        info!(
            chunks = index.len(),
            bytes = index.stored(),
            capacity,
            ?deletion,
            "opened the chunk store"
        );
        Ok(Self {
            data_dir,
            deletion,
            index: Mutex::new(index),
            folders: [const { Mutex::new(()) }; FOLDERS],
            closed: AtomicBool::new(false),
            reads: AtomicU64::new(0),
            lacking: Mutex::default(),
            #[cfg(feature = "sim")]
            mistake: std::sync::OnceLock::new(),
        })
    }

    fn close(&self) -> Result<(), StoreError> {
        let folders: Vec<_> = self.folders.iter().map(lock).collect();
        self.closed.store(true, Ordering::Relaxed);
        drop(folders);
        let ages = self.index().ages(self.now());
        let chunks = ages.len();
        ages::save(&self.data_dir, ages).map_err(store_error)?;
        info!(chunks, "saved the chunk ages");
        Ok(())
    }

    /// Asks about each chunk while its folder is locked. It locks every folder only once, because
    /// it may have to wait for a write each time.
    fn answer<T: Default>(
        &self,
        ids: &[ChunkId],
        ask: impl Fn(&mut Index, ChunkId) -> T,
    ) -> Result<Vec<T>, StoreError> {
        let mut answers: Vec<_> = ids.iter().map(|_| T::default()).collect();
        let mut asked: Vec<_> = ids.iter().zip(&mut answers).collect();
        asked.sort_unstable_by_key(|(id, _)| **id);
        for same_folder in asked.chunk_by_mut(|(a, _), (b, _)| folder(**a) == folder(**b)) {
            let Some((first, _)) = same_folder.first() else {
                continue;
            };
            let _folder = self.lock_folder(**first)?;
            for (id, answer) in same_folder {
                **answer = ask(&mut self.index(), **id);
            }
        }
        Ok(answers)
    }

    fn put(&self, id: ChunkId, data: &[u8], origin: Origin) -> Result<(), StoreError> {
        let size = chunk_size(data.len() as u64)
            .ok_or_else(|| StoreError::Failed(TooLarge(data.len()).into()))?;
        if ChunkId::of(data) != id {
            return Err(StoreError::WrongHash(id));
        }

        let _folder = self.lock_folder(id)?;
        let last_use = self.index().last_use(id);
        if self.index().size(id).is_some() {
            match self.load(id) {
                Ok(Some(_)) => {
                    match origin {
                        Origin::Upload => {
                            self.index().mark_used(id, self.now());
                        }
                        Origin::Repair { .. } => {}
                    }
                    return Ok(());
                }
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
        let now = self.now();
        let last_use = match origin {
            Origin::Upload => LastUse::at(now),
            // An upload may still rely on the damaged copy that this one replaces.
            Origin::Repair { unused_for } => last_use.unwrap_or(LastUse::before(now, unused_for)),
        };
        index.insert(id, size, last_use);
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
        let _folder = self.lock_folder(id)?;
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

    fn delete_if(
        &self,
        id: ChunkId,
        decide: impl FnOnce(Option<Duration>) -> Decision,
    ) -> Result<bool, StoreError> {
        let only_reports = match self.deletion {
            Deletion::Off => return Ok(false),
            Deletion::Report => true,
            Deletion::Delete => false,
        };
        let _folder = self.lock_folder(id)?;
        let unused_for = self.index().age(id, self.now());
        match decide(unused_for) {
            Decision::Delete => {}
            Decision::Keep | Decision::Fetch | Decision::Ask => return Ok(false),
        }
        if only_reports {
            debug!(chunk = %id, ?unused_for, "this node no longer needs a chunk");
        } else {
            self.delete(id).map_err(store_error)?;
            debug!(chunk = %id, ?unused_for, "deleted a chunk");
        }
        Ok(true)
    }

    /// The caller holds the folder's lock.
    fn delete(&self, id: ChunkId) -> io::Result<()> {
        self.index().remove(id);
        let path = chunk_path(&self.data_dir.chunks(), id);
        // No sync: after a power cut the chunk may be back, but it is still whole.
        match self.data_dir.env.disk.remove_file(&path) {
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            removed => removed,
        }
    }

    /// The caller holds the folder's lock, so no good copy can have just arrived.
    fn forget_damaged(&self, id: ChunkId) {
        #[cfg(feature = "sim")]
        if self.mistake.get() == Some(&crate::Mistake::KeepDamaged) {
            return;
        }
        if !self.index().forget_damaged(id) {
            return;
        }
        error!(chunk = %id, "a stored chunk is missing or damaged");
        let path = chunk_path(&self.data_dir.chunks(), id);
        if let Err(error) = set_aside(&self.data_dir, &path) {
            warn!(chunk = %id, %error, "cannot move a damaged chunk to bad/");
        }
    }

    fn forget_unreadable(&self, id: ChunkId) -> Result<(), StoreError> {
        let _folder = self.lock_folder(id)?;
        match self.load(id) {
            Ok(Some(_)) => {}
            Ok(None) => self.forget_damaged(id),
            Err(error) => {
                if self.index().forget_damaged(id) {
                    error!(chunk = %id, %error, "a stored chunk cannot be read");
                }
            }
        }
        Ok(())
    }

    fn index(&self) -> MutexGuard<'_, Index> {
        lock(&self.index)
    }

    fn lock_folder(&self, id: ChunkId) -> Result<MutexGuard<'_, ()>, StoreError> {
        let folder = lock(&self.folders[folder(id)]);
        if self.closed.load(Ordering::Relaxed) {
            return Err(StoreError::Unavailable(Closed.into()));
        }
        Ok(folder)
    }

    fn now(&self) -> Instant {
        now(&self.data_dir)
    }
}

fn now(data_dir: &DataDir) -> Instant {
    data_dir.env.clock.instant().into_std()
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn folder(id: ChunkId) -> usize {
    let [first_byte, ..] = *id.as_bytes();
    first_byte.into()
}

fn chunk_path(chunks: &Path, id: ChunkId) -> PathBuf {
    let name = id.to_string();
    chunks.join(&name[..2]).join(name)
}

fn chunk_file(chunks: &Path, entry: &DirEntry) -> Option<(ChunkId, u32)> {
    let EntryKind::File { size } = entry.kind else {
        return None;
    };
    let id = named_after(entry)?;
    (chunk_path(chunks, id) == entry.path).then_some((id, chunk_size(size)?))
}

fn named_after(file: &DirEntry) -> Option<ChunkId> {
    file.path.file_name()?.to_str()?.parse().ok()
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
