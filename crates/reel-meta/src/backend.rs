use redb::{BackendError, StorageBackend};
use reel_env::File;

/// Runs redb on a `reel-env` disk. It cannot lock the file, so the data directory has a lock.
#[derive(Debug)]
pub(crate) struct Backend(pub(crate) Box<dyn File>);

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
