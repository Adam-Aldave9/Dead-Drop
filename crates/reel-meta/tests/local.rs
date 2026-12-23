//! The log on a real disk. `sim/tests/metadata.rs` breaks it on a simulated one.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{path::Path, sync::Arc};

use redb::TableDefinition;
use reel_env::Env;
use reel_meta::{LocalMetadata, LogError};
use reel_types::{
    Change, ChunkId, Command, Entry, Metadata, Object, Outcome, RequestId, Timestamp, UploadId,
    VideoId,
};
use tokio::task::JoinSet;

/// What nodes have on their disks, one entry per line.
const STORED: &str = include_str!("entries.jsonl");

async fn open(folder: &Path) -> Result<LocalMetadata, LogError> {
    LocalMetadata::open(Env::real(), folder.to_owned()).await
}

fn write_log<'a>(folder: &Path, entries: impl IntoIterator<Item = &'a str>) {
    let database = redb::Database::builder()
        .create(folder.join("meta.redb"))
        .unwrap();
    let transaction = database.begin_write().unwrap();
    {
        let table = TableDefinition::<u64, &[u8]>::new("entries");
        let mut table = transaction.open_table(table).unwrap();
        for (index, entry) in (0..).zip(entries) {
            table.insert(index, entry.as_bytes()).unwrap();
        }
    }
    transaction.commit().unwrap();
}

fn examples() -> [Entry; 2] {
    let upload_id = UploadId::from_bytes([0xa1; 16]);
    let chunks = vec![ChunkId::of(b"reel"), ChunkId::of(b"s")];
    [
        Entry {
            request_id: RequestId::from_bytes([1; 16]),
            proposed_at: Timestamp::from_millis(1_800_000_000_000),
            command: Command::OpenUpload {
                upload_id,
                deadline: Timestamp::from_millis(1_800_043_200_000),
            },
        },
        Entry {
            request_id: RequestId::from_bytes([2; 16]),
            proposed_at: Timestamp::from_millis(1_800_000_060_000),
            command: Command::CommitVideo {
                upload_id,
                video_id: VideoId::from_bytes([0xb2; 16]),
                title: "Größe \"1\"".into(),
                media_type: "video/mp4".into(),
                object: Object::new(5, 4, chunks).unwrap(),
            },
        },
    ]
}

/// If this fails, a node can no longer read the log it already has.
#[test]
fn entries_are_still_written_as_before() {
    let written: String = examples()
        .iter()
        .map(|entry| serde_json::to_string(entry).unwrap() + "\n")
        .collect();
    assert_eq!(written, STORED);
}

#[tokio::test]
async fn a_log_written_before_can_still_be_read() {
    let folder = tempfile::tempdir().unwrap();
    write_log(folder.path(), STORED.lines());
    let metadata = open(folder.path()).await.unwrap();
    let videos = metadata.videos().await.unwrap();
    let [video] = videos.as_slice() else {
        panic!("{videos:?}");
    };
    assert_eq!(video.title, "Größe \"1\"");
    assert_eq!(video.original.size(), 5);
}

#[tokio::test]
async fn an_entry_that_cannot_be_read_stops_the_start() {
    let folder = tempfile::tempdir().unwrap();
    let unknown = STORED
        .lines()
        .next()
        .unwrap()
        .replace("open_upload", "unknown");
    write_log(folder.path(), STORED.lines().chain([unknown.as_str()]));
    let error = open(folder.path()).await.err().unwrap();
    assert!(
        matches!(error, LogError::Unreadable { index: 2, .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_restart_brings_back_uploads_opened_at_the_same_time() {
    let folder = tempfile::tempdir().unwrap();
    let metadata = Arc::new(open(folder.path()).await.unwrap());
    let mut requests = JoinSet::new();
    for number in 0..20 {
        let metadata = Arc::clone(&metadata);
        requests.spawn(async move {
            let request_id = RequestId::from_bytes([number; 16]);
            metadata.propose(request_id, Change::OpenUpload).await
        });
    }
    let opened = requests.join_all().await;
    drop(metadata);

    let metadata = open(folder.path()).await.unwrap();
    for outcome in opened {
        let Outcome::UploadOpened(upload) = outcome.unwrap() else {
            panic!("an upload was not opened");
        };
        assert_eq!(metadata.upload(upload.id).await.unwrap(), Some(upload));
    }
}
