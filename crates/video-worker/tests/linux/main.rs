//! Runs real programs, which needs the limits of Linux. The tests that need FFmpeg are ignored,
//! because it has to be the version in the image:
//! `docker build --target linux-tests .` runs all of them.

#![cfg(target_os = "linux")]
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

mod broken_programs;
mod clips;
mod harmful_files;
mod lost_nodes;
mod parts;
mod plans;

use std::{
    collections::BTreeMap,
    ffi::OsString,
    path::{Path, PathBuf},
    process::Command,
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use bytes::Bytes;
use video_env::Env;
use video_types::{ChunkCopy, ChunkId, Chunks, Homes, NodeId, Object, Reply, StoreError};

/// Small, so that even a short clip has many chunks.
const CHUNK_SIZE: usize = 64 * 1024;
const POLL: Duration = Duration::from_millis(5);

/// Keeps chunks in memory.
#[derive(Default)]
struct Stored(Mutex<BTreeMap<ChunkId, Bytes>>);

impl Stored {
    fn with(file: &[u8]) -> (Self, Object) {
        let stored = Self::default();
        let chunks: Vec<_> = file
            .chunks(CHUNK_SIZE)
            .map(|data| (ChunkId::of(data), Bytes::copy_from_slice(data)))
            .collect();
        let ids = chunks.iter().map(|(id, _)| *id).collect();
        stored.lock().extend(chunks);
        let object = Object::new(file.len() as u64, CHUNK_SIZE as u32, ids).unwrap();
        (stored, object)
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<ChunkId, Bytes>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Chunks for Stored {
    fn put(&self, id: ChunkId, data: Bytes) -> Reply<'_, ()> {
        self.lock().insert(id, data);
        Box::pin(async { Ok(()) })
    }

    fn get(&self, id: ChunkId, _: Homes) -> Reply<'_, ChunkCopy> {
        let node = NodeId::new(1);
        let found = self.lock().get(&id).cloned();
        let copy = found.map(|data| ChunkCopy { node, data });
        Box::pin(async move { copy.ok_or(StoreError::NotFound(id)) })
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        let stored = self.lock();
        let sizes = ids.iter().map(|id| Some(stored.get(id)?.len() as u32));
        let sizes = sizes.collect();
        Box::pin(async move { Ok(sizes) })
    }
}

/// Runs FFmpeg by hand, without limits, and returns the file that it makes.
fn make(folder: &Path, name: &str, arguments: &str) -> Vec<u8> {
    let path = folder.join(name);
    let made = Command::new("ffmpeg")
        .args(["-nostdin", "-v", "error", "-y"])
        .args(arguments.split_whitespace())
        .arg(&path)
        .status();
    assert!(made.unwrap().success(), "{name}");
    let file = Env::real().disk.open(&path).unwrap();
    let mut data = vec![0; file.size().unwrap() as usize];
    file.read_at(0, &mut data).unwrap();
    data
}

fn files_in(folder: &Path) -> Vec<PathBuf> {
    let entries = Env::real().disk.read_dir(folder).unwrap().into_iter();
    entries.map(|entry| entry.path).collect()
}

fn options(text: &str) -> Vec<OsString> {
    text.split_whitespace().map(OsString::from).collect()
}

async fn until(is_so: impl Fn() -> bool) {
    let env = Env::real();
    let waiting = async {
        while !is_so() {
            env.clock.sleep(POLL).await;
        }
    };
    let limit = Duration::from_secs(20);
    env.timeout(limit, waiting).await.unwrap();
}
