//! Runs the real `reeld` program.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    io::{BufRead, BufReader, Read},
    path::Path,
    process::{Child, ChildStdout, Command, Stdio},
    time::Duration,
};

use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use reel_env::Env;
use reel_types::{
    ChunkId, MAX_CHUNK_SIZE,
    api::{CommitUpload, MissingParts, OpenedUpload, StoredPart, VideoInfo},
};

const LIMIT: Duration = Duration::from_secs(20);

/// Killed without warning when it is dropped.
struct Node {
    process: Child,
    port: u16,
    /// Kept open, because the node goes on logging.
    _log: BufReader<ChildStdout>,
}

impl Node {
    fn start(data_dir: &Path) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_reeld"))
            .args(["--listen", "127.0.0.1:0", "--capacity", "100000000"])
            .arg("--data-dir")
            .arg(data_dir)
            .env_remove("RUST_LOG")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut log = BufReader::new(process.stdout.take().unwrap());
        let port = log
            .by_ref()
            .lines()
            .find_map(|line| {
                let line = line.unwrap();
                let (_, port) = line.split_once("listening address=127.0.0.1:")?;
                Some(port.parse().unwrap())
            })
            .unwrap();
        Self {
            process,
            port,
            _log: log,
        }
    }

    async fn send(
        &self,
        method: Method,
        path: &str,
        body: impl Into<Bytes>,
    ) -> (StatusCode, Bytes) {
        let env = Env::real();
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "node")
            .header("content-type", "application/json")
            .body(Full::new(body.into()))
            .unwrap();
        let exchange = async {
            let stream = env.network.connect("127.0.0.1", self.port).await.unwrap();
            let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await.unwrap();
            let connection = tokio::spawn(connection);
            let (head, body) = sender.send_request(request).await.unwrap().into_parts();
            let body = body.collect().await.unwrap().to_bytes();
            drop(sender);
            connection.await.unwrap().unwrap();
            (head.status, body)
        };
        env.timeout(LIMIT, exchange).await.unwrap()
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[tokio::test]
async fn an_upload_and_its_video_survive_kills() {
    let folder = tempfile::tempdir().unwrap();
    let part_size = MAX_CHUNK_SIZE as usize;
    let data: Vec<u8> = (0..part_size as u32 + 1_000)
        .map(|n| (n % 251) as u8)
        .collect();
    let parts: Vec<_> = data.chunks(part_size).map(ChunkId::of).collect();

    let node = Node::start(folder.path());
    let (status, body) = node.send(Method::POST, "/v1/uploads", "").await;
    assert_eq!(status, StatusCode::CREATED);
    let upload: OpenedUpload = serde_json::from_slice(&body).unwrap();
    assert_eq!(upload.part_size, MAX_CHUNK_SIZE);
    let upload = format!("/v1/uploads/{}", upload.id);
    let send_part = async |node: &Node, number: usize| {
        let path = format!("{upload}/parts/{number}");
        let part = data.chunks(part_size).nth(number).unwrap().to_vec();
        let (_, body) = node.send(Method::PUT, &path, part).await;
        let stored: StoredPart = serde_json::from_slice(&body).unwrap();
        assert_eq!(stored.hash, parts[number]);
    };
    send_part(&node, 0).await;
    drop(node);

    let node = Node::start(folder.path());
    let commit = serde_json::to_vec(&CommitUpload {
        title: "Video".into(),
        media_type: "video/mp4".into(),
        parts: parts.clone(),
    });
    let commit = Bytes::from(commit.unwrap());
    let path = format!("{upload}/commit");
    let (status, body) = node.send(Method::POST, &path, commit.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let missing: MissingParts = serde_json::from_slice(&body).unwrap();
    assert_eq!(missing.missing, parts[1..]);
    send_part(&node, 1).await;
    let (status, body) = node.send(Method::POST, &path, commit).await;
    assert_eq!(status, StatusCode::OK);
    let video: VideoInfo = serde_json::from_slice(&body).unwrap();
    drop(node);

    let node = Node::start(folder.path());
    let path = format!("/v1/videos/{}/original", video.id);
    let (status, body) = node.send(Method::GET, &path, "").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body == data);
}
