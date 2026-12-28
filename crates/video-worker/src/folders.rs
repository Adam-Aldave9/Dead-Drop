use std::{
    io::{self, ErrorKind},
    path::{Path, PathBuf},
};

use tracing::warn;
use video_env::{Disk, Env, JobLost, Lock};
use video_types::LeaseToken;

/// Where the jobs of one worker leave their files until these are stored as chunks.
pub struct JobFolders {
    env: Env,
    jobs: PathBuf,
    _lock: Lock,
}

#[derive(Debug, thiserror::Error)]
pub enum FolderError {
    #[error("another worker is using the folder")]
    InUse,
    #[error("cannot use the folder")]
    Disk(#[from] io::Error),
    #[error(transparent)]
    JobLost(#[from] JobLost),
}

impl JobFolders {
    /// `root` must exist already. Removes what an earlier worker has left in it.
    pub async fn open(env: Env, root: PathBuf) -> Result<Self, FolderError> {
        let disk = env.disk.clone();
        let preparing = env.blocking(move || prepare(&*disk, &root));
        let (jobs, lock) = preparing.await??;
        Ok(Self {
            env,
            jobs,
            _lock: lock,
        })
    }

    pub async fn create(&self, token: LeaseToken) -> Result<JobFolder, FolderError> {
        let (env, path) = (self.env.clone(), self.jobs.join(token.to_string()));
        let creating = self.env.blocking(move || {
            env.disk.create_dir(&path)?;
            Ok(JobFolder { env, path })
        });
        creating.await?
    }
}

fn prepare(disk: &dyn Disk, root: &Path) -> Result<(PathBuf, Lock), FolderError> {
    let lock = disk
        .lock(&root.join("worker.lock"))
        .map_err(|error| match error.kind() {
            ErrorKind::WouldBlock => FolderError::InUse,
            _ => FolderError::Disk(error),
        })?;
    let jobs = root.join("jobs");
    match remove(disk, &jobs) {
        Err(error) if error.kind() != ErrorKind::NotFound => return Err(error.into()),
        _ => disk.create_dir(&jobs)?,
    }
    Ok((jobs, lock))
}

/// A program that was just killed can still finish making one more file, so this tries twice.
fn remove(disk: &dyn Disk, folder: &Path) -> io::Result<()> {
    match disk.remove_dir_all(folder) {
        Err(error) if error.kind() == ErrorKind::DirectoryNotEmpty => disk.remove_dir_all(folder),
        removed => removed,
    }
}

/// Dropping it removes the folder with all its files.
#[must_use = "dropping this removes the folder"]
pub struct JobFolder {
    env: Env,
    path: PathBuf,
}

impl JobFolder {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for JobFolder {
    fn drop(&mut self) {
        let (disk, path) = (self.env.disk.clone(), self.path.clone());
        self.env.start_blocking(move || {
            if let Err(error) = remove(&*disk, &path) {
                warn!(folder = %path.display(), %error, "the files of a job stay until the next start");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    async fn open(root: &Path) -> Result<JobFolders, FolderError> {
        JobFolders::open(Env::real(), root.to_owned()).await
    }

    fn names(folder: &Path) -> Vec<String> {
        let entries = Env::real().disk.read_dir(folder).unwrap().into_iter();
        let names = entries.map(|entry| entry.path.file_name().unwrap().to_owned());
        names.map(|name| name.into_string().unwrap()).collect()
    }

    #[tokio::test]
    async fn the_folder_of_a_job_goes_away_with_its_files() {
        let root = tempfile::tempdir().unwrap();
        let folders = open(root.path()).await.unwrap();
        let first = folders.create(LeaseToken::new(1)).await.unwrap();
        let second = folders.create(LeaseToken::new(2)).await.unwrap();
        let disk = Env::real().disk;
        disk.create_new(&first.path().join("000.m4s")).unwrap();
        let jobs = root.path().join("jobs");
        assert_eq!(names(&jobs), ["1", "2"]);
        drop(first);
        while names(&jobs) != ["2"] {
            Env::real().clock.sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(names(second.path()), [""; 0]);
    }

    #[tokio::test]
    async fn a_folder_that_is_in_use_stays_as_it_is() {
        let root = tempfile::tempdir().unwrap();
        let folders = open(root.path()).await.unwrap();
        let first = folders.create(LeaseToken::new(1)).await.unwrap();
        let again = folders.create(LeaseToken::new(1)).await;
        assert!(matches!(again, Err(FolderError::Disk(_))));
        drop(again);
        Env::real().clock.sleep(Duration::from_millis(50)).await;
        assert!(first.path().exists());
    }

    #[tokio::test]
    async fn a_start_removes_what_the_last_worker_left() {
        let root = tempfile::tempdir().unwrap();
        let disk = Env::real().disk;
        disk.create_new(&root.path().join("other")).unwrap();
        let folders = open(root.path()).await.unwrap();
        // The worker is killed, so nothing is dropped.
        let left = folders.create(LeaseToken::new(1)).await.unwrap();
        disk.create_new(&left.path().join("000.m4s")).unwrap();
        std::mem::forget(left);
        assert!(matches!(open(root.path()).await, Err(FolderError::InUse)));
        drop(folders);

        let folders = open(root.path()).await.unwrap();
        assert_eq!(names(&root.path().join("jobs")), [""; 0]);
        assert_eq!(names(root.path()), ["jobs", "other", "worker.lock"]);
        drop(folders.create(LeaseToken::new(1)).await.unwrap());
    }

    #[tokio::test]
    async fn a_missing_folder_is_an_error() {
        let root = tempfile::tempdir().unwrap();
        let missing = open(&root.path().join("missing")).await;
        assert!(matches!(missing, Err(FolderError::Disk(_))));
    }
}
