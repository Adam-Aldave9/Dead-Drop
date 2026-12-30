//! When a gateway looks at a file to tell what it is.

use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use video_types::{
    Change, ChunkCopy, ChunkId, Chunks, FileKind, Homes, ImageFormat, Metadata, Outcome,
    Processing, Reply, RequestId, StoreError, Upload, UploadId, Video, VideoId,
};

use crate::{
    library::{NODE, send_to},
    limits::commit,
};

/// Has two copies of every chunk, on nodes that can stop answering right after they said so.
struct Picture {
    can_be_read: bool,
}

impl Chunks for Picture {
    fn put(&self, _: ChunkId, _: Bytes) -> Reply<'_, ()> {
        Box::pin(async { Err(StoreError::Full) })
    }

    fn get(&self, _: ChunkId, _: Homes) -> Reply<'_, ChunkCopy> {
        Box::pin(async {
            if !self.can_be_read {
                return Err(StoreError::Unavailable("no node answers".into()));
            }
            Ok(ChunkCopy {
                node: NODE,
                data: Bytes::from_static(b"\x89PNG\r\n\x1a\n"),
            })
        })
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        Box::pin(async move { Ok(vec![Some(8); ids.len()]) })
    }
}

/// Remembers what was proposed, and saves nothing.
#[derive(Default)]
struct Proposals(Mutex<Vec<Change>>);

impl Metadata for Proposals {
    fn propose(&self, _: RequestId, change: Change) -> Reply<'_, Outcome> {
        self.0.lock().unwrap().push(change);
        Box::pin(async { Err(StoreError::Unavailable("nothing is saved here".into())) })
    }

    fn video(&self, _: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        Box::pin(async { Ok(None) })
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn processing(&self, _: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        Box::pin(async { Ok(None) })
    }

    fn upload(&self, _: UploadId) -> Reply<'_, Option<Upload>> {
        Box::pin(async { Ok(None) })
    }
}

async fn proposed(can_be_read: bool) -> Vec<Change> {
    let proposals = Arc::<Proposals>::default();
    let add = |services: &mut video_gateway::Services| {
        services.chunks = Arc::new(Picture { can_be_read });
        services.metadata = proposals.clone();
    };
    let answer = send_to(add, commit(1)).await;
    answer.assert_refused(503, "the store cannot answer right now");
    let changes = proposals.0.lock().unwrap();
    changes.clone()
}

#[tokio::test]
async fn a_file_is_proposed_only_once_its_first_bytes_have_told_its_kind() {
    let [Change::CommitVideo { kind, .. }] = &proposed(true).await[..] else {
        panic!("the file was not proposed once");
    };
    assert_eq!(*kind, FileKind::Image(ImageFormat::Png));
    assert_eq!(proposed(false).await, []);
}
