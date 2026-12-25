//! Several threads use one chunk at the same time. Every answer must fit some order of the calls.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    collections::HashSet,
    io,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use reel_env::{DirEntry, Disk, Env, File, Lock};
use reel_storage::{ChunkStore, DataDir, Decision, Deletion};
use reel_types::{ChunkId, Chunks, NodeChunks, StoreError};
use tokio::{sync::Barrier, task::JoinSet};

const THREADS: usize = 4;
const OLD: Duration = Duration::from_hours(24);

#[derive(Debug, Clone, Copy)]
enum Call {
    Put,
    Confirm,
    Have,
    Get,
    Delete,
    /// Deletes the chunk only if no upload has used it for [`OLD`].
    DeleteOld,
}

/// What a call says about the chunk.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Effect {
    Stores,
    Deletes,
    FindsIt,
    FindsNothing,
}

#[derive(Debug, Clone, Copy)]
struct Record {
    effect: Effect,
    began: u64,
    ended: u64,
}

fn chunk() -> (ChunkId, Bytes) {
    let data = Bytes::from(vec![7; 1_000]);
    (ChunkId::of(&data), data)
}

async fn open(env: Env, folder: &Path) -> ChunkStore {
    let data_dir = DataDir::open(env, folder.to_owned()).await.unwrap();
    ChunkStore::open(data_dir, u64::MAX, Deletion::Delete)
        .await
        .unwrap()
}

async fn make(store: &ChunkStore, call: Call) -> Effect {
    let (id, data) = chunk();
    let finds = |found| {
        if found {
            Effect::FindsIt
        } else {
            Effect::FindsNothing
        }
    };
    match call {
        Call::Put => {
            store.put(id, data).await.unwrap();
            Effect::Stores
        }
        Call::Confirm => {
            let sizes = store.confirm(vec![id]).await.unwrap();
            finds(sizes == [Some(data.len() as u32)])
        }
        Call::Have => finds(store.have(vec![id]).await.unwrap() == [true]),
        Call::Get => match store.get(id).await {
            Ok(read) => {
                assert_eq!(read, data);
                Effect::FindsIt
            }
            Err(StoreError::NotFound(_)) => Effect::FindsNothing,
            Err(error) => panic!("{error:?}"),
        },
        Call::Delete => {
            assert!(store.delete_if(id, |_| Decision::Delete).await.unwrap());
            Effect::Deletes
        }
        Call::DeleteOld => {
            let decide = |unused_for| match unused_for {
                Some(unused_for) if unused_for >= OLD => Decision::Delete,
                Some(_) | None => Decision::Keep,
            };
            if store.delete_if(id, decide).await.unwrap() {
                Effect::Deletes
            } else {
                finds(store.unused_for(id).is_some())
            }
        }
    }
}

/// Whether the calls could have happened one after the other. A call that ended before another one
/// began must also come first in that order.
fn fits_some_order(records: &[Record], stored: bool) -> bool {
    let all = (1_u32 << records.len()) - 1;
    let mut seen = HashSet::new();
    let mut open = vec![(0_u32, stored)];
    while let Some((done, stored)) = open.pop() {
        if done == all {
            return true;
        }
        if !seen.insert((done, stored)) {
            continue;
        }
        let left = || (0..records.len()).filter(|record| done >> record & 1 == 0);
        let first_end = left().map(|record| records[record].ended).min();
        for record in left() {
            if Some(records[record].began) > first_end {
                continue;
            }
            let after = match records[record].effect {
                Effect::Stores => true,
                Effect::Deletes => false,
                Effect::FindsIt if stored => true,
                Effect::FindsNothing if !stored => false,
                Effect::FindsIt | Effect::FindsNothing => continue,
            };
            open.push((done | 1 << record, after));
        }
    }
    false
}

#[test]
fn an_impossible_order_is_noticed() {
    let record = |effect, began, ended| Record {
        effect,
        began,
        ended,
    };
    let delete = record(Effect::Deletes, 1, 4);
    let during = record(Effect::FindsIt, 2, 3);
    let after = record(Effect::FindsIt, 5, 6);
    assert!(fits_some_order(&[delete, during], true));
    assert!(!fits_some_order(&[delete, during], false));
    assert!(!fits_some_order(&[delete, after], true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_is_told_of_a_chunk_that_was_already_deleted() {
    const CALLS_EACH: usize = 4;
    let calls = [
        [Call::Put, Call::Have, Call::Delete, Call::Confirm],
        [Call::Confirm, Call::Put, Call::Get, Call::Have],
        [Call::Delete, Call::Confirm, Call::Put, Call::Get],
        [Call::Have, Call::Get, Call::Confirm, Call::Delete],
    ];
    let folder = tempfile::tempdir().unwrap();
    let store = open(Env::real(), folder.path()).await;
    let (id, _) = chunk();

    for round in 0..100 {
        let stored = store.have(vec![id]).await.unwrap() == [true];
        let time = Arc::new(AtomicU64::new(0));
        let start = Arc::new(Barrier::new(THREADS));
        let mut threads = JoinSet::new();
        for (thread, calls) in calls.into_iter().enumerate() {
            let (store, time, start) = (store.clone(), Arc::clone(&time), Arc::clone(&start));
            threads.spawn(async move {
                start.wait().await;
                let mut records = Vec::new();
                for step in 0..CALLS_EACH {
                    let call = calls[(step + round * (thread + 1)) % CALLS_EACH];
                    let began = time.fetch_add(1, Ordering::SeqCst);
                    let effect = make(&store, call).await;
                    let ended = time.fetch_add(1, Ordering::SeqCst);
                    records.push(Record {
                        effect,
                        began,
                        ended,
                    });
                }
                records
            });
        }
        let records = threads.join_all().await.concat();
        assert!(fits_some_order(&records, stored), "{records:#?}");
    }
}

/// Stops the next thread that has opened a chunk, until it is told to go on.
struct PausingDisk {
    disk: Arc<dyn Disk>,
    armed: AtomicBool,
    paused: std::sync::Barrier,
    go_on: std::sync::Barrier,
}

impl PausingDisk {
    fn new() -> Self {
        Self {
            disk: Env::real().disk,
            armed: AtomicBool::new(false),
            paused: std::sync::Barrier::new(2),
            go_on: std::sync::Barrier::new(2),
        }
    }
}

impl Disk for PausingDisk {
    fn open(&self, path: &Path) -> io::Result<Box<dyn File>> {
        let file = self.disk.open(path);
        if path.ends_with(chunk().0.to_string()) && self.armed.swap(false, Ordering::SeqCst) {
            self.paused.wait();
            self.go_on.wait();
        }
        file
    }

    fn create_new(&self, path: &Path) -> io::Result<Box<dyn File>> {
        self.disk.create_new(path)
    }

    fn open_or_create(&self, path: &Path) -> io::Result<Box<dyn File>> {
        self.disk.open_or_create(path)
    }

    fn create_dir(&self, path: &Path) -> io::Result<()> {
        self.disk.create_dir(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.disk.read_dir(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.disk.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.disk.remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.disk.remove_dir_all(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.disk.sync_dir(path)
    }

    fn lock(&self, path: &Path) -> io::Result<Lock> {
        self.disk.lock(path)
    }
}

/// An upload sends an old chunk again, and the node is asked about it or stopped before the write
/// is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_overtakes_the_write_of_a_chunk() {
    let folder = tempfile::tempdir().unwrap();
    let ages = folder.path().join("ages.json");
    let (id, _) = chunk();
    make(&open(Env::real(), folder.path()).await, Call::Put).await;

    for call in [
        Some(Call::Confirm),
        Some(Call::Have),
        Some(Call::Delete),
        Some(Call::DeleteOld),
        None,
    ] {
        let file = Env::real().disk.open_or_create(&ages).unwrap();
        let saved = format!(r#"{{"{id}":{}}}"#, OLD.as_millis());
        file.write_at(0, saved.as_bytes()).unwrap();
        let disk = Arc::new(PausingDisk::new());
        let mut env = Env::real();
        env.disk = Arc::clone(&disk) as Arc<_>;
        let store = open(env.clone(), folder.path()).await;
        assert!(store.unused_for(id) >= Some(OLD));

        disk.armed.store(true, Ordering::SeqCst);
        let writer = store.clone();
        let written = tokio::spawn(async move { writer.put(id, chunk().1).await });
        let paused = Arc::clone(&disk);
        env.blocking(move || paused.paused.wait()).await.unwrap();
        let other = store.clone();
        let effect = tokio::spawn(async move {
            match call {
                Some(call) => Some(make(&other, call).await),
                None => {
                    other.close().await.unwrap();
                    None
                }
            }
        });
        env.clock.sleep(Duration::from_millis(50)).await;
        let waits = !effect.is_finished();
        disk.go_on.wait();
        written.await.unwrap().unwrap();
        assert!(waits, "{call:?} did not wait");

        let expected = match call {
            Some(Call::Delete) => Some(Effect::Deletes),
            Some(Call::Put | Call::Confirm | Call::Have | Call::Get | Call::DeleteOld) => {
                Some(Effect::FindsIt)
            }
            None => None,
        };
        assert_eq!(effect.await.unwrap(), expected);
        drop(store);
        let store = open(Env::real(), folder.path()).await;
        assert!(store.unused_for(id) < Some(OLD), "{call:?}");
        make(&store, Call::Put).await;
    }
}

/// An upload uses the chunk after the node has decided to delete it, but before it is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_overtakes_the_deletion_of_a_chunk() {
    let folder = tempfile::tempdir().unwrap();
    let env = Env::real();
    let store = open(env.clone(), folder.path()).await;
    let (id, _) = chunk();
    for (call, expected) in [
        (Call::Put, Effect::Stores),
        (Call::Confirm, Effect::FindsNothing),
        (Call::Have, Effect::FindsNothing),
    ] {
        make(&store, Call::Put).await;
        let [decided, go_on] = [(); 2].map(|()| Arc::new(std::sync::Barrier::new(2)));
        let (deciding, waiting) = (Arc::clone(&decided), Arc::clone(&go_on));
        let deleter = store.clone();
        let deleted = tokio::spawn(async move {
            let decide = move |_| {
                deciding.wait();
                waiting.wait();
                Decision::Delete
            };
            deleter.delete_if(id, decide).await
        });
        env.blocking(move || decided.wait()).await.unwrap();
        let other = store.clone();
        let effect = tokio::spawn(async move { make(&other, call).await });
        env.clock.sleep(Duration::from_millis(50)).await;
        let waits = !effect.is_finished();
        go_on.wait();
        assert!(deleted.await.unwrap().unwrap());
        assert!(waits, "{call:?} did not wait");
        assert_eq!(effect.await.unwrap(), expected, "{call:?}");
        let is_stored = expected == Effect::Stores;
        assert_eq!(store.have(vec![id]).await.unwrap(), [is_stored]);
        assert_eq!(store.get(id).await.is_ok(), is_stored);
    }
}

/// The reader still has the damaged file open when a good one takes its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_good_copy_is_not_moved_away_by_somebody_who_saw_the_damaged_one() {
    let folder = tempfile::tempdir().unwrap();
    let disk = Arc::new(PausingDisk::new());
    let mut env = Env::real();
    env.disk = Arc::clone(&disk) as Arc<_>;
    let store = open(env.clone(), folder.path()).await;
    let (id, data) = chunk();
    for _ in 0..5 {
        make(&store, Call::Put).await;
        let name = id.to_string();
        let path = folder.path().join("chunks").join(&name[..2]).join(name);
        let file = env.disk.open_or_create(&path).unwrap();
        file.write_at(500, &[data[500] ^ 1]).unwrap();

        disk.armed.store(true, Ordering::SeqCst);
        let reader = store.clone();
        let read = tokio::spawn(async move { reader.get(id).await });
        let paused = Arc::clone(&disk);
        env.blocking(move || paused.paused.wait()).await.unwrap();
        make(&store, Call::Put).await;
        disk.go_on.wait();
        assert_eq!(read.await.unwrap().unwrap(), data);
        assert_eq!(make(&store, Call::Have).await, Effect::FindsIt);
        assert_eq!(make(&store, Call::Get).await, Effect::FindsIt);
    }
}
