//! Databases of redb on the disk of the environment.

use std::{io::ErrorKind, path::Path};

use redb::{BackendError, Database, StorageBackend, WriteTransaction};

use crate::{Disk, File};

/// Most of a database is read once, at start, so there is little to gain from redb's default of
/// 1 GiB.
const CACHE_SIZE: usize = 16 * 1024 * 1024;

/// Opens a database, or creates it with what `fill` writes. It then has all of that or does
/// not exist.
pub fn open(
    disk: &dyn Disk,
    folder: &Path,
    name: &str,
    fill: impl FnOnce(&WriteTransaction) -> Result<(), redb::Error>,
) -> Result<Database, redb::Error> {
    let path = folder.join(name);
    match disk.open(&path) {
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {
            create(disk, &folder.join(format!("{name}.new")), &path, fill)?;
        }
        Err(error) => return Err(error.into()),
    }
    // Also needed for a file that exists: a kill may have come between its rename and this.
    disk.sync_dir(folder)?;
    Ok(open_file(disk.open_or_create(&path)?)?)
}

/// redb cannot open a file that it was still creating when the node died, so `path` only
/// ever names a finished one.
fn create(
    disk: &dyn Disk,
    unfinished: &Path,
    path: &Path,
    fill: impl FnOnce(&WriteTransaction) -> Result<(), redb::Error>,
) -> Result<(), redb::Error> {
    let file = disk.open_or_create(unfinished)?;
    file.set_len(0)?;
    let database = open_file(file)?;
    let transaction = database.begin_write()?;
    fill(&transaction)?;
    transaction.commit()?;
    database.close()?;
    disk.rename(unfinished, path)?;
    Ok(())
}

fn open_file(file: Box<dyn File>) -> Result<Database, redb::DatabaseError> {
    Database::builder()
        .set_cache_size(CACHE_SIZE)
        // Without this, redb may panic on a damaged file.
        .set_check_integrity_on_open(true)
        .create_with_backend(Backend(file))
}

/// Runs redb on a [`Disk`]. It cannot lock the file, so the data directory has a lock.
#[derive(Debug)]
struct Backend(Box<dyn File>);

impl StorageBackend for Backend {
    fn len(&self) -> Result<u64, BackendError> {
        Ok(self.0.size()?)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        Ok(self.0.read_at(offset, out)?)
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        Ok(self.0.set_len(len)?)
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        Ok(self.0.sync()?)
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        Ok(self.0.write_at(offset, data)?)
    }
}
