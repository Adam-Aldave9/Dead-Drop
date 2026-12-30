//! How large a file can be. [`LARGEST_FILE`] is two full parts and a half.

use std::sync::Arc;

use axum::body::Bytes;
use video_types::{ChunkCopy, ChunkId, Chunks, Homes, Reply, StoreError};

use crate::library::{Answer, LARGEST_FILE, NODE, send, send_to};

const UPLOAD: &str = "/v1/uploads/00112233445566778899aabbccddeeff";

/// Has the parts of one file, which have these sizes.
struct Parts(Vec<u32>);

impl Chunks for Parts {
    fn put(&self, _: ChunkId, _: Bytes) -> Reply<'_, ()> {
        Box::pin(async { Err(StoreError::Full) })
    }

    fn get(&self, _: ChunkId, _: Homes) -> Reply<'_, ChunkCopy> {
        let copy = ChunkCopy {
            node: NODE,
            data: "data".into(),
        };
        Box::pin(async { Ok(copy) })
    }

    fn confirm(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        Box::pin(async { Ok(self.0.iter().copied().map(Some).collect()) })
    }
}

fn with_body(method: &str, path: &str, body: &str) -> String {
    let size = body.len();
    format!(
        "{method} {UPLOAD}/{path} HTTP/1.1\r\nhost: gateway\r\nconnection: close\r\n\
         content-type: application/json\r\ncontent-length: {size}\r\n\r\n{body}"
    )
}

pub fn commit(parts: usize) -> String {
    let parts: Vec<_> = (0..parts)
        .map(|part| format!(r#""{}""#, ChunkId::of(&part.to_le_bytes())))
        .collect();
    let parts = parts.join(",");
    let body = format!(
        r#"{{"title":"talk","name":"talk.mp4","media_type":"video/mp4","parts":[{parts}]}}"#
    );
    with_body("POST", "commit", &body)
}

async fn commit_stored(sizes: &[u32]) -> Answer {
    let stored = Arc::new(Parts(sizes.to_vec()));
    send_to(|services| services.chunks = stored, commit(sizes.len())).await
}

#[tokio::test]
async fn a_client_can_ask_for_the_limit() {
    let request = "GET /v1/limits HTTP/1.1\r\nhost: gateway\r\nconnection: close\r\n\r\n";
    let answer = send(request.to_owned()).await;
    assert_eq!(answer.status, 200, "{}", answer.body);
    let limit = format!(r#"{{"largest_file":{LARGEST_FILE}}}"#);
    assert_eq!(answer.body, limit);
}

#[tokio::test]
async fn a_part_must_end_within_the_limit() {
    let part = async |number: usize, size: usize| {
        let path = format!("parts/{number}");
        send(with_body("PUT", &path, &"x".repeat(size))).await
    };
    // This gateway knows no upload, but it looks at the size first.
    for (number, size) in [(0, 1_000), (1, 1_000), (2, 500)] {
        let answer = part(number, size).await;
        answer.assert_refused(404, "the upload is unknown");
    }
    for (number, size) in [(2, 501), (3, 1), (16_383, 1)] {
        let answer = part(number, size).await;
        answer.assert_refused(413, "a file has at most 2500 bytes");
    }
}

#[tokio::test]
async fn a_client_hears_that_its_file_is_too_large_before_it_sends_a_part() {
    // Three parts can fit, if the last one is small enough.
    let answer = send(commit(3)).await;
    answer.assert_refused(404, "the upload is unknown");
    let answer = send(commit(4)).await;
    answer.assert_refused(413, "a file has at most 2500 bytes");
}

#[tokio::test]
async fn a_file_above_the_limit_is_never_saved() {
    let answer = commit_stored(&[1_000, 1_000, 501]).await;
    answer.assert_refused(413, "a file has at most 2500 bytes");
    // It gets as far as this gateway can take it, which saves nothing.
    let answer = commit_stored(&[1_000, 1_000, 500]).await;
    answer.assert_refused(503, "");
}
