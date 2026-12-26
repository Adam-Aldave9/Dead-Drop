use std::{
    collections::BTreeSet,
    io, mem,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use turmoil::fs::shim::std::fs;

use crate::{DirEntry, Disk, EntryKind, File, Lock};

/// Never synced, so it is gone after a power cut.
const POWER: &str = "/.sim/power";
const HIDDEN: &str = "/.sim";

/// The disk of the turmoil host that uses it. Unsynced data is lost when the host crashes.
#[derive(Debug, Clone, Default)]
pub struct SimDisk {
    capacity: Option<u64>,
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// One call fails, and later ones work again.
    FailOnce,
    /// Every call fails from then on, as if the machine had died there.
    Stop,
}

#[derive(Debug, Default)]
struct State {
    locked: BTreeSet<PathBuf>,
    /// Folders whose names a power cut would take. turmoil already saves such a name when
    /// the folder itself is synced, but a real disk promises it only for the folder above.
    unsaved: BTreeSet<PathBuf>,
    plan: Option<Plan>,
}

#[derive(Debug)]
struct Plan {
    calls_left: u64,
    fault: Fault,
    reached: bool,
}

impl SimDisk {
    pub fn new() -> Self {
        Self::default()
    }

    /// The most bytes that all files together can have.
    pub fn with_capacity(bytes: u64) -> Self {
        Self {
            capacity: Some(bytes),
            ..Self::default()
        }
    }

    /// Lets this many more calls succeed before the fault. turmoil can only crash a
    /// host between its steps, so this is the way to stop inside a blocking job.
    pub fn break_after(&self, calls: u64, fault: Fault) {
        self.state().plan = Some(Plan {
            calls_left: calls,
            fault,
            reached: false,
        });
    }

    pub fn fault_reached(&self) -> bool {
        self.state().plan.as_ref().is_some_and(|plan| plan.reached)
    }

    /// Ends the fault, and returns whether any call reached it.
    pub fn repair(&self) -> bool {
        self.state().plan.take().is_some_and(|plan| plan.reached)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn call(&self) -> io::Result<()> {
        // A node that is still open when its simulation ends has no disk any more.
        if !turmoil::in_simulation() {
            return Err(io::Error::other("the simulation is over"));
        }
        let mut state = self.state();
        if !state.unsaved.is_empty() && !fs::exists(POWER) {
            for folder in mem::take(&mut state.unsaved) {
                remove_folder(&folder)?;
            }
        }
        let Some(plan) = &mut state.plan else {
            return Ok(());
        };
        if plan.calls_left > 0 {
            plan.calls_left -= 1;
            return Ok(());
        }
        let fails = !plan.reached || plan.fault == Fault::Stop;
        plan.reached = true;
        if fails {
            return Err(io::Error::other("simulated disk fault"));
        }
        Ok(())
    }

    fn open_with(&self, options: &fs::OpenOptions, path: &Path) -> io::Result<Box<dyn File>> {
        Ok(Box::new(SimFile {
            disk: self.clone(),
            file: options.open(path)?,
        }))
    }

    fn check_room(&self, extra: u64) -> io::Result<()> {
        let Some(capacity) = self.capacity else {
            return Ok(());
        };
        if used(Path::new("/"))?.saturating_add(extra) > capacity {
            return Err(io::ErrorKind::StorageFull.into());
        }
        Ok(())
    }
}

fn used(folder: &Path) -> io::Result<u64> {
    entries(folder)?
        .into_iter()
        .try_fold(0, |total, entry| match entry.kind {
            EntryKind::File { size } => Ok(total + size),
            EntryKind::Folder => Ok(total + used(&entry.path)?),
            EntryKind::Other => Ok(total),
        })
}

fn entries(folder: &Path) -> io::Result<Vec<DirEntry>> {
    let mut entries = fs::read_dir(folder)?
        .filter(|entry| {
            !entry
                .as_ref()
                .is_ok_and(|entry| entry.path() == Path::new(HIDDEN))
        })
        .map(|entry| {
            let path = entry?.path();
            let metadata = fs::symlink_metadata(&path)?;
            let kind = if metadata.is_file() {
                EntryKind::File {
                    size: metadata.len(),
                }
            } else if metadata.is_dir() {
                EntryKind::Folder
            } else {
                EntryKind::Other
            };
            Ok(DirEntry { path, kind })
        })
        .collect::<io::Result<Vec<_>>>()?;
    // turmoil lists them in a different order in every run.
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(entries)
}

/// Does this for good, and only right after a power cut, when nothing else is unsynced.
fn remove_folder(folder: &Path) -> io::Result<()> {
    if !fs::exists(folder) {
        return Ok(());
    }
    for entry in entries(folder)? {
        match entry.kind {
            EntryKind::Folder => remove_folder(&entry.path)?,
            EntryKind::File { .. } | EntryKind::Other => fs::remove_file(&entry.path)?,
        }
    }
    fs::sync_dir(folder)?;
    fs::remove_dir(folder)?;
    folder.parent().map_or(Ok(()), fs::sync_dir)
}

/// turmoil reports most errors without a kind, unlike a real disk.
fn require(path: &Path) -> io::Result<()> {
    if fs::exists(path) {
        Ok(())
    } else {
        Err(io::ErrorKind::NotFound.into())
    }
}

fn read_and_write() -> fs::OpenOptions {
    let mut options = fs::OpenOptions::new();
    options.read(true).write(true);
    options
}

impl Disk for SimDisk {
    fn open(&self, path: &Path) -> io::Result<Box<dyn File>> {
        self.call()?;
        self.open_with(fs::OpenOptions::new().read(true), path)
    }

    fn create_new(&self, path: &Path) -> io::Result<Box<dyn File>> {
        self.call()?;
        self.open_with(read_and_write().create_new(true), path)
    }

    fn open_or_create(&self, path: &Path) -> io::Result<Box<dyn File>> {
        self.call()?;
        self.open_with(read_and_write().create(true), path)
    }

    fn create_dir(&self, path: &Path) -> io::Result<()> {
        self.call()?;
        if fs::exists(path) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        path.parent().map_or(Ok(()), require)?;
        fs::create_dir(path)?;
        self.state().unsaved.insert(path.to_owned());
        if !fs::exists(POWER) {
            if !fs::exists(HIDDEN) {
                fs::create_dir(HIDDEN)?;
            }
            read_and_write().create(true).open(POWER)?;
        }
        Ok(())
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.call()?;
        entries(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.call()?;
        require(from)?;
        to.parent().map_or(Ok(()), require)?;
        fs::rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.call()?;
        fs::remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.call()?;
        fs::remove_dir_all(path)?;
        self.state()
            .unsaved
            .retain(|folder| !folder.starts_with(path));
        Ok(())
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.call()?;
        require(path)?;
        fs::sync_dir(path)?;
        let mut state = self.state();
        state.unsaved.retain(|folder| folder.parent() != Some(path));
        Ok(())
    }

    fn lock(&self, path: &Path) -> io::Result<Lock> {
        self.call()?;
        read_and_write().create(true).open(path)?;
        if !self.state().locked.insert(path.to_owned()) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(Lock::new(HeldLock {
            disk: self.clone(),
            path: path.to_owned(),
        }))
    }
}

struct HeldLock {
    disk: SimDisk,
    path: PathBuf,
}

impl Drop for HeldLock {
    fn drop(&mut self) {
        self.disk.state().locked.remove(&self.path);
    }
}

#[derive(Debug)]
struct SimFile {
    disk: SimDisk,
    file: fs::File,
}

impl SimFile {
    fn grow(&self, size: u64, new_size: u64) -> io::Result<()> {
        self.disk.check_room(new_size - size)?;
        self.file.set_len(new_size)?;
        // turmoil gives back old bytes when a file shrinks and grows again without a sync.
        // Only those are cleared, because a crash can tear a write but not a new length.
        let mut added = vec![0; usize::try_from(new_size - size).map_err(io::Error::other)?];
        self.file.read_exact_at(&mut added, size)?;
        if let Some(last) = added.iter().rposition(|byte| *byte != 0) {
            self.file.write_all_at(&vec![0; last + 1], size)?;
        }
        Ok(())
    }
}

impl File for SimFile {
    fn size(&self) -> io::Result<u64> {
        self.disk.call()?;
        Ok(self.file.metadata()?.len())
    }

    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.disk.call()?;
        self.file.read_exact_at(buffer, offset)
    }

    fn write_at(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.disk.call()?;
        let size = self.file.metadata()?.len();
        let end = offset.saturating_add(data.len() as u64);
        self.disk.check_room(end.saturating_sub(size))?;
        if offset > size {
            self.grow(size, offset)?;
        }
        self.file.write_all_at(data, offset)
    }

    fn set_len(&self, new_size: u64) -> io::Result<()> {
        self.disk.call()?;
        let size = self.file.metadata()?.len();
        if new_size > size {
            return self.grow(size, new_size);
        }
        self.file.set_len(new_size)
    }

    fn sync(&self) -> io::Result<()> {
        self.disk.call()?;
        self.file.sync_all()
    }
}
