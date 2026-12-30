use std::{
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use video_env::{Disk, Env, JobLost, Lock};

/// It goes up whenever a node could not read what an older version has left in its folder.
const LAYOUT_VERSION: u32 = 3;

/// A node's folder. It stays locked until the last clone is dropped.
#[derive(Clone)]
pub struct DataDir {
    pub(crate) env: Env,
    root: PathBuf,
    _lock: Arc<Lock>,
}

#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    #[error("another process is using the data directory")]
    InUse,
    #[error("the data directory has layout version {0}, but this node needs {LAYOUT_VERSION}")]
    UnknownLayout(u32),
    #[error("format.json is not valid")]
    InvalidFormat(#[from] serde_json::Error),
    #[error("cannot read or write the data directory")]
    Disk(#[from] io::Error),
    #[error(transparent)]
    JobLost(#[from] JobLost),
}

#[derive(Serialize, Deserialize)]
struct Format {
    version: u32,
}

impl DataDir {
    /// The folder must exist already, so a volume that is not mounted is an error.
    pub async fn open(env: Env, root: PathBuf) -> Result<Self, OpenError> {
        let blocking = env.clone();
        blocking.blocking(move || Self::prepare(env, root)).await?
    }

    fn prepare(env: Env, root: PathBuf) -> Result<Self, OpenError> {
        let lock = env
            .disk
            .lock(&root.join("lock"))
            .map_err(|error| match error.kind() {
                ErrorKind::WouldBlock => OpenError::InUse,
                _ => OpenError::Disk(error),
            })?;
        let data_dir = Self {
            env,
            root,
            _lock: Arc::new(lock),
        };
        let disk = &data_dir.env.disk;

        let format = data_dir.format()?;
        if let Some(Format { version }) = format
            && version != LAYOUT_VERSION
        {
            return Err(OpenError::UnknownLayout(version));
        }

        ensure_folder(disk.as_ref(), &data_dir.tmp())?;
        for unfinished in disk.read_dir(&data_dir.tmp())? {
            disk.remove_file(&unfinished.path)?;
        }
        if format.is_none() {
            let format = serde_json::to_vec(&Format {
                version: LAYOUT_VERSION,
            })?;
            data_dir.replace(&data_dir.format_path(), &format)?;
        }
        ensure_folder(disk.as_ref(), &data_dir.chunks())?;
        ensure_folder(disk.as_ref(), &data_dir.bad())?;
        data_dir.sync()?;
        Ok(data_dir)
    }

    fn format(&self) -> Result<Option<Format>, OpenError> {
        let json = self.read(&self.format_path())?;
        Ok(json.map(|json| serde_json::from_slice(&json)).transpose()?)
    }

    /// Returns `None` if there is no such file.
    pub(crate) fn read(&self, path: &Path) -> io::Result<Option<Vec<u8>>> {
        let file = match self.env.disk.open(path) {
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            file => file?,
        };
        let mut data = vec![0; usize::try_from(file.size()?).map_err(io::Error::other)?];
        file.read_at(0, &mut data)?;
        Ok(Some(data))
    }

    pub(crate) fn sync(&self) -> io::Result<()> {
        self.env.disk.sync_dir(&self.root)
    }

    fn format_path(&self) -> PathBuf {
        self.root.join("format.json")
    }

    pub(crate) fn ages_path(&self) -> PathBuf {
        self.root.join("ages.json")
    }

    fn tmp(&self) -> PathBuf {
        self.root.join("tmp")
    }

    pub(crate) fn chunks(&self) -> PathBuf {
        self.root.join("chunks")
    }

    /// Damaged chunks, each under its old name.
    pub(crate) fn bad(&self) -> PathBuf {
        self.root.join("bad")
    }

    /// Leaves the target whole at every moment. It is durable only after the caller
    /// syncs its folder.
    pub(crate) fn replace(&self, target: &Path, data: &[u8]) -> io::Result<()> {
        let disk = &self.env.disk;
        // turmoil can lose a file if its temporary name was used before.
        let name = format!("{:032x}", u128::from_be_bytes(self.env.random_bytes()));
        let temporary = self.tmp().join(name);
        let replaced = disk.create_new(&temporary).and_then(|file| {
            file.write_at(0, data)?;
            file.sync()?;
            disk.rename(&temporary, target)
        });
        if replaced.is_err() {
            // If this fails too, the next start removes the file.
            let _ = disk.remove_file(&temporary);
        }
        replaced
    }
}

pub(crate) fn ensure_folder(disk: &dyn Disk, path: &Path) -> io::Result<()> {
    match disk.create_dir(path) {
        Err(error) if error.kind() == ErrorKind::AlreadyExists => Ok(()),
        created => created,
    }
}
