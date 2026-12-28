use std::{
    fmt::Debug,
    fs, io,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
};

/// Every call blocks, so make them inside [`Env::blocking`](crate::Env::blocking).
///
/// Creating, renaming or removing an entry is durable only after [`Disk::sync_dir`]
/// on its folder.
pub trait Disk: Send + Sync {
    fn open(&self, path: &Path) -> io::Result<Box<dyn File>>;

    /// Fails if the file exists.
    fn create_new(&self, path: &Path) -> io::Result<Box<dyn File>>;

    fn open_or_create(&self, path: &Path) -> io::Result<Box<dyn File>>;

    fn create_dir(&self, path: &Path) -> io::Result<()>;

    /// The entries of a folder, sorted by path. Leaves out what goes away meanwhile.
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>>;

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;

    fn remove_file(&self, path: &Path) -> io::Result<()>;

    /// Removes a folder and everything in it.
    fn remove_dir_all(&self, path: &Path) -> io::Result<()>;

    fn sync_dir(&self, path: &Path) -> io::Result<()>;

    /// Locks a file, creating it if needed, until the result is dropped. Fails with
    /// [`io::ErrorKind::WouldBlock`] if it is already locked.
    fn lock(&self, path: &Path) -> io::Result<Lock>;
}

pub trait File: Debug + Send + Sync {
    fn size(&self) -> io::Result<u64>;

    /// Fills the whole buffer, or fails if the file ends first.
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()>;

    fn write_at(&self, offset: u64, data: &[u8]) -> io::Result<()>;

    fn set_len(&self, size: u64) -> io::Result<()>;

    fn sync(&self) -> io::Result<()>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
    pub path: PathBuf,
    pub kind: EntryKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryKind {
    File { size: u64 },
    Folder,
    Other,
}

#[must_use = "dropping this releases the lock"]
pub struct Lock {
    _held: Box<dyn Send + Sync>,
}

impl Lock {
    pub(crate) fn new(held: impl Send + Sync + 'static) -> Self {
        Self {
            _held: Box::new(held),
        }
    }
}

pub(crate) struct LocalDisk;

impl Disk for LocalDisk {
    fn open(&self, path: &Path) -> io::Result<Box<dyn File>> {
        Ok(Box::new(fs::File::open(path)?))
    }

    fn create_new(&self, path: &Path) -> io::Result<Box<dyn File>> {
        let file = fs::File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        Ok(Box::new(file))
    }

    fn open_or_create(&self, path: &Path) -> io::Result<Box<dyn File>> {
        Ok(Box::new(open_or_create(path)?))
    }

    fn create_dir(&self, path: &Path) -> io::Result<()> {
        fs::create_dir(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        let mut entries = fs::read_dir(path)?
            .map(|entry| {
                let entry = entry?;
                let metadata = match entry.metadata() {
                    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
                    metadata => metadata?,
                };
                let kind = if metadata.is_file() {
                    EntryKind::File {
                        size: metadata.len(),
                    }
                } else if metadata.is_dir() {
                    EntryKind::Folder
                } else {
                    EntryKind::Other
                };
                Ok(Some(DirEntry {
                    path: entry.path(),
                    kind,
                }))
            })
            .filter_map(io::Result::transpose)
            .collect::<io::Result<Vec<_>>>()?;
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(entries)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        fs::remove_dir_all(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        fs::File::open(path)?.sync_all()
    }

    fn lock(&self, path: &Path) -> io::Result<Lock> {
        let file = open_or_create(path)?;
        file.try_lock()?;
        Ok(Lock::new(file))
    }
}

fn open_or_create(path: &Path) -> io::Result<fs::File> {
    fs::File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
}

impl File for fs::File {
    fn size(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }

    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.read_exact_at(buffer, offset)
    }

    fn write_at(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.write_all_at(data, offset)
    }

    fn set_len(&self, size: u64) -> io::Result<()> {
        fs::File::set_len(self, size)
    }

    fn sync(&self) -> io::Result<()> {
        self.sync_all()
    }
}
