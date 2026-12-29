//! The chunk store on a real disk and real threads. Crashes are tested in `sim/`.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};

use bytes::Bytes;
use tempfile::TempDir;
use tokio::task::JoinSet;
use video_env::Env;
use video_storage::{ChunkStore, DataDir, Decision, Deletion, OpenError};
use video_types::{ChunkId, Counters, MAX_CHUNK_SIZE, NodeChunks, StoreError};

const NO_LIMIT: u64 = u64::MAX;

async fn open(folder: &TempDir, capacity: u64) -> ChunkStore {
    open_with(folder, capacity, Deletion::Delete).await
}

async fn open_with(folder: &TempDir, capacity: u64, deletion: Deletion) -> ChunkStore {
    let data_dir = DataDir::open(Env::real(), folder.path().to_owned());
    ChunkStore::open(data_dir.await.unwrap(), capacity, deletion)
        .await
        .unwrap()
}

async fn delete(store: &ChunkStore, id: ChunkId) -> Result<bool, StoreError> {
    store.delete_if(id, |_| Decision::Delete).await
}

fn chunk(fill: u8, size: usize) -> (ChunkId, Bytes) {
    let data = Bytes::from(vec![fill; size]);
    (ChunkId::of(&data), data)
}

fn path(folder: &TempDir, id: ChunkId) -> PathBuf {
    let name = id.to_string();
    folder.path().join("chunks").join(&name[..2]).join(name)
}

fn write(path: &Path, data: &[u8]) {
    let file = Env::real().disk.open_or_create(path).unwrap();
    file.set_len(0).unwrap();
    file.write_at(0, data).unwrap();
}

fn names(folder: &Path) -> Vec<String> {
    let entries = Env::real().disk.read_dir(folder).unwrap();
    entries
        .iter()
        .map(|entry| entry.path.file_name().unwrap().display().to_string())
        .collect()
}

async fn is_missing(store: &ChunkStore, id: ChunkId) -> bool {
    matches!(store.get(id).await, Err(StoreError::NotFound(missing)) if missing == id)
        && store.confirm(vec![id]).await.unwrap() == [None]
}

#[tokio::test]
async fn chunks_are_kept_until_they_are_deleted() {
    let folder = tempfile::tempdir().unwrap();
    let store = open(&folder, NO_LIMIT).await;
    let (first, first_data) = chunk(1, MAX_CHUNK_SIZE as usize);
    let (second, second_data) = chunk(2, 10);
    assert!(is_missing(&store, first).await);

    store.put(first, first_data.clone()).await.unwrap();
    store.put(second, second_data.clone()).await.unwrap();
    store.put(second, second_data.clone()).await.unwrap();
    drop(store);

    let store = open(&folder, NO_LIMIT).await;
    assert_eq!(store.get(first).await.unwrap(), first_data);
    assert_eq!(store.get(second).await.unwrap(), second_data);
    let (unknown, _) = chunk(3, 10);
    assert_eq!(
        store.confirm(vec![second, unknown, first]).await.unwrap(),
        [Some(10), None, Some(MAX_CHUNK_SIZE)]
    );

    delete(&store, first).await.unwrap();
    delete(&store, first).await.unwrap();
    assert!(is_missing(&store, first).await);
    drop(store);
    assert!(is_missing(&open(&folder, NO_LIMIT).await, first).await);
}

#[tokio::test]
async fn only_the_decision_to_delete_deletes_and_only_if_that_is_switched_on() {
    let folder = tempfile::tempdir().unwrap();
    let (id, data) = chunk(1, 10);
    for deletion in [Deletion::default(), Deletion::Report, Deletion::Delete] {
        let store = open_with(&folder, NO_LIMIT, deletion).await;
        store.put(id, data.clone()).await.unwrap();
        for decision in [Decision::Keep, Decision::Fetch, Decision::Ask] {
            assert!(!store.delete_if(id, move |_| decision).await.unwrap());
            assert_eq!(store.get(id).await.unwrap(), data);
        }
        let had_to_go = delete(&store, id).await.unwrap();
        assert_eq!(had_to_go, deletion != Deletion::Off);
        assert_eq!(is_missing(&store, id).await, deletion == Deletion::Delete);
        assert_eq!(path(&folder, id).exists(), deletion != Deletion::Delete);
    }
    assert_eq!(Deletion::default(), Deletion::Off);
}

#[tokio::test]
async fn a_chunk_must_match_its_hash_and_fit() {
    let folder = tempfile::tempdir().unwrap();
    let store = open(&folder, NO_LIMIT).await;
    let (id, _) = chunk(1, 10);
    let (_, other_data) = chunk(2, 10);
    assert!(matches!(
        store.put(id, other_data).await,
        Err(StoreError::WrongHash(wrong)) if wrong == id
    ));

    let (large, large_data) = chunk(1, MAX_CHUNK_SIZE as usize + 1);
    assert!(matches!(
        store.put(large, large_data).await,
        Err(StoreError::Failed(_))
    ));
    assert!(is_missing(&store, id).await && is_missing(&store, large).await);
}

#[tokio::test]
async fn a_damaged_chunk_counts_as_missing_until_it_is_sent_again() {
    let folder = tempfile::tempdir().unwrap();
    let store = open(&folder, 100).await;
    let (id, data) = chunk(1, 100);
    let mut flipped = data.to_vec();
    flipped[50] ^= 1;
    let longer = [&data[..], &[1]].concat();

    for damaged in [&flipped[..], &data[..99], &longer, &[]] {
        store.put(id, data.clone()).await.unwrap();
        write(&path(&folder, id), damaged);
        assert!(is_missing(&store, id).await);

        store.put(id, data.clone()).await.unwrap();
        write(&path(&folder, id), damaged);
        store.put(id, data.clone()).await.unwrap();
        assert_eq!(store.get(id).await.unwrap(), data);
    }

    Env::real().disk.remove_file(&path(&folder, id)).unwrap();
    assert!(is_missing(&store, id).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_stays_stored_if_it_is_read_while_it_is_replaced() {
    let folder = tempfile::tempdir().unwrap();
    let store = open(&folder, NO_LIMIT).await;
    let (id, data) = chunk(1, 200_000);
    store.put(id, data.clone()).await.unwrap();

    for _ in 0..50 {
        write(&path(&folder, id), &data[1..]);
        let mut readers = JoinSet::new();
        for _ in 0..4 {
            let store = store.clone();
            readers.spawn(async move { store.get(id).await });
        }
        store.put(id, data.clone()).await.unwrap();
        for read in readers.join_all().await {
            assert!(read.is_err() || read.unwrap() == data);
        }
        assert_eq!(store.get(id).await.unwrap(), data);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_at_the_same_time_stay_under_the_limit() {
    let folder = tempfile::tempdir().unwrap();
    let store = open(&folder, 3_500).await;
    let mut writers = JoinSet::new();
    for fill in 0..20 {
        let store = store.clone();
        let (id, data) = chunk(fill, 1_000);
        writers.spawn(async move { (id, store.put(id, data).await) });
    }

    let (stored, refused): (Vec<_>, Vec<_>) = writers
        .join_all()
        .await
        .into_iter()
        .partition(|(_, result)| result.is_ok());
    assert_eq!(stored.len(), 3);
    for (id, result) in refused {
        assert!(matches!(result, Err(StoreError::Full)));
        assert!(is_missing(&store, id).await);
        assert_eq!(names(path(&folder, id).parent().unwrap()).len(), 0);
    }
    assert_eq!(names(&folder.path().join("tmp")).len(), 0);
}

#[tokio::test]
async fn the_limit_counts_what_is_stored_now() {
    let folder = tempfile::tempdir().unwrap();
    let store = open(&folder, 100).await;
    let (first, first_data) = chunk(1, 60);
    let (second, second_data) = chunk(2, 41);
    store.put(first, first_data.clone()).await.unwrap();
    let refused = store.put(second, second_data.clone()).await;
    assert!(matches!(refused, Err(StoreError::Full)));
    store.put(first, first_data.clone()).await.unwrap();

    delete(&store, first).await.unwrap();
    store.put(second, second_data.clone()).await.unwrap();
    drop(store);

    let store = open(&folder, 10).await;
    assert_eq!(store.get(second).await.unwrap(), second_data);
    let (small, small_data) = chunk(3, 1);
    assert!(matches!(
        store.put(small, small_data).await,
        Err(StoreError::Full)
    ));
}

#[tokio::test]
async fn the_counters_say_what_is_stored_and_was_read() {
    let folder = tempfile::tempdir().unwrap();
    let store = open(&folder, NO_LIMIT).await;
    let (first, first_data) = chunk(1, 60);
    let (second, second_data) = chunk(2, 41);
    store.put(first, first_data.clone()).await.unwrap();
    store.put(first, first_data).await.unwrap();
    store.put(second, second_data).await.unwrap();
    store.confirm(vec![first]).await.unwrap();
    let mut expected = Counters {
        chunks: 2,
        bytes: 101,
        reads: 0,
        missing: None,
        missing_extra: BTreeMap::new(),
    };
    assert_eq!(store.counters(), expected);

    store.get(first).await.unwrap();
    store.get(second).await.unwrap();
    delete(&store, first).await.unwrap();
    assert!(is_missing(&store, first).await);
    expected = Counters {
        chunks: 1,
        bytes: 41,
        reads: 2,
        missing: None,
        missing_extra: BTreeMap::new(),
    };
    assert_eq!(store.counters(), expected);
    drop(store);
    expected.reads = 0;
    assert_eq!(open(&folder, NO_LIMIT).await.counters(), expected);
}

#[tokio::test]
async fn a_closed_store_only_reads() {
    let folder = tempfile::tempdir().unwrap();
    let store = open(&folder, NO_LIMIT).await;
    let (id, data) = chunk(1, 10);
    store.put(id, data.clone()).await.unwrap();
    store.close().await.unwrap();

    let closed = |result| matches!(result, Err(StoreError::Unavailable(_)));
    assert!(closed(store.put(id, data.clone()).await));
    assert!(closed(delete(&store, id).await.map(drop)));
    assert!(closed(store.confirm(vec![id]).await.map(drop)));
    assert!(closed(store.have(vec![id]).await.map(drop)));
    assert_eq!(store.get(id).await.unwrap(), data);
    store.close().await.unwrap();
}

#[tokio::test]
async fn a_start_uses_the_saved_ages_once() {
    let folder = tempfile::tempdir().unwrap();
    let ages = folder.path().join("ages.json");
    let store = open(&folder, NO_LIMIT).await;
    let [(old, old_data), (new, new_data), (gone, _)] = [1, 2, 3].map(|fill| chunk(fill, 10));
    store.put(old, old_data).await.unwrap();
    store.put(new, new_data).await.unwrap();
    drop(store);

    let day = Duration::from_hours(24);
    let saved = format!(r#"{{"{old}":{0},"{gone}":{0}}}"#, day.as_millis());
    write(&ages, saved.as_bytes());
    let store = open(&folder, NO_LIMIT).await;
    assert!(store.unused_for(old) >= Some(day));
    assert!(store.unused_for(new).unwrap() < day);
    assert_eq!(store.unused_for(gone), None);
    drop(store);

    let store = open(&folder, NO_LIMIT).await;
    assert!(store.unused_for(old).unwrap() < day);
    drop(store);

    for damaged in [
        "",
        "[]",
        &saved[..saved.len() - 1],
        &saved.replace(':', ":-"),
    ] {
        write(&ages, damaged.as_bytes());
        let store = open(&folder, NO_LIMIT).await;
        assert!(store.unused_for(old).unwrap() < day, "{damaged}");
        assert!(!names(folder.path()).contains(&"ages.json".to_owned()));
    }
}

#[tokio::test]
async fn a_start_ignores_files_that_are_not_chunks() {
    let folder = tempfile::tempdir().unwrap();
    let store = open(&folder, NO_LIMIT).await;
    let (id, data) = chunk(1, 10);
    store.put(id, data.clone()).await.unwrap();
    drop(store);

    let chunk_folder = path(&folder, id).parent().unwrap().to_owned();
    write(&chunk_folder.join("notes"), b"text");
    let (elsewhere, elsewhere_data) = chunk(2, 10);
    write(&chunk_folder.join(elsewhere.to_string()), &elsewhere_data);
    write(&folder.path().join("tmp/unfinished"), b"half");

    let store = open(&folder, 20).await;
    assert_eq!(store.get(id).await.unwrap(), data);
    assert!(is_missing(&store, elsewhere).await);
    assert_eq!(names(&folder.path().join("tmp")).len(), 0);
    store.put(elsewhere, elsewhere_data).await.unwrap();
}

#[tokio::test]
async fn only_one_node_can_use_a_folder() {
    let folder = tempfile::tempdir().unwrap();
    let store = open(&folder, NO_LIMIT).await;
    let second = DataDir::open(Env::real(), folder.path().to_owned()).await;
    assert!(matches!(second, Err(OpenError::InUse)));
    drop(store);
    open(&folder, NO_LIMIT).await;
}

#[tokio::test]
async fn an_unknown_layout_is_refused_and_left_alone() {
    let folder = tempfile::tempdir().unwrap();
    let format = folder.path().join("format.json");
    for version in [2, 4] {
        write(
            &format,
            format!(r#"{{"version":{version},"node":7}}"#).as_bytes(),
        );
        let refused = DataDir::open(Env::real(), folder.path().to_owned()).await;
        assert!(matches!(refused, Err(OpenError::UnknownLayout(found)) if found == version));
    }

    write(&format, b"");
    let refused = DataDir::open(Env::real(), folder.path().to_owned()).await;
    assert!(matches!(refused, Err(OpenError::InvalidFormat(_))));
    assert_eq!(names(folder.path()), ["format.json", "lock"]);
}

#[tokio::test]
async fn a_missing_folder_is_an_error() {
    let folder = tempfile::tempdir().unwrap();
    let missing = DataDir::open(Env::real(), folder.path().join("missing")).await;
    assert!(matches!(missing, Err(OpenError::Disk(_))));
}
