//! Runs the real `reeld` program.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    io::{self, BufRead, BufReader, Read},
    net::SocketAddr,
    path::Path,
    process::{Child, ChildStdout, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicU16, Ordering},
    },
    time::Duration,
};

use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    client::conn::http1,
};
use hyper_util::rt::TokioIo;
use reel_cli::Progress;
use reel_env::{BoxFuture, Connection, Env, Listener, Network};
use reel_types::{
    ChunkId, MAX_CHUNK_SIZE,
    api::{CommitUpload, MissingParts, OpenedUpload, StoredPart, VideoInfo},
};
use tokio::{sync::watch, task::JoinHandle};

const LIMIT: Duration = Duration::from_secs(20);
const MIB: usize = 1024 * 1024;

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
            .args(["--listen", "127.0.0.1:0", "--capacity", "2000000000"])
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
        let exchange = async {
            let (response, connection) = self.exchange(method, path, body).await;
            let (head, body) = response.into_parts();
            let body = body.collect().await.unwrap().to_bytes();
            connection.await.unwrap().unwrap();
            (head.status, body)
        };
        env.timeout(LIMIT, exchange).await.unwrap()
    }

    async fn exchange(
        &self,
        method: Method,
        path: &str,
        body: impl Into<Bytes>,
    ) -> (Response<Incoming>, JoinHandle<hyper::Result<()>>) {
        let network = Env::real().network;
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "node")
            .header("content-type", "application/json")
            .body(Full::new(body.into()))
            .unwrap();
        let stream = network.connect("127.0.0.1", self.port).await.unwrap();
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await.unwrap();
        let connection = tokio::spawn(connection);
        (sender.send_request(request).await.unwrap(), connection)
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

/// Leads to the node that runs now, because each start gets a new port.
struct ToNode {
    network: Arc<dyn Network>,
    port: Arc<AtomicU16>,
}

impl Network for ToNode {
    fn listen(&self, address: SocketAddr) -> BoxFuture<'_, io::Result<Box<dyn Listener>>> {
        self.network.listen(address)
    }

    fn connect<'a>(&'a self, _: &'a str, _: u16) -> BoxFuture<'a, io::Result<Connection>> {
        let port = self.port.load(Ordering::Relaxed);
        self.network.connect("127.0.0.1", port)
    }
}

#[derive(Default)]
struct Seen {
    parts_sent: usize,
    failures: usize,
}

/// Every eight bytes are different, so a part in the wrong place shows.
fn block(number: usize) -> Vec<u8> {
    let first = number * MIB / 8;
    (first..first + MIB / 8)
        .flat_map(|n| (n as u64).to_le_bytes())
        .collect()
}

async fn put_through_kills(mebibytes: usize) {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("talk.mp4");
    let mut env = Env::real();
    let file = env.disk.create_new(&path).unwrap();
    for number in 0..mebibytes {
        let offset = (number * MIB) as u64;
        file.write_at(offset, &block(number)).unwrap();
    }
    let data_dir = folder.path().join("data");
    env.disk.create_dir(&data_dir).unwrap();

    let mut node = Node::start(&data_dir);
    let port = Arc::new(AtomicU16::new(node.port));
    let (report, mut seen) = watch::channel(Seen::default());
    env.network = Arc::new(ToNode {
        network: env.network,
        port: Arc::clone(&port),
    });
    let uploading = tokio::spawn(async move {
        let gateway = "http://node".parse().unwrap();
        let note = move |progress: Progress<'_>| {
            report.send_modify(|seen| match progress {
                Progress::Read { .. } => {}
                Progress::Sent { parts, .. } => seen.parts_sent = parts,
                Progress::Waiting(_) => seen.failures += 1,
            });
        };
        reel_cli::put(env, gateway, &path, note).await
    });

    let parts = mebibytes * MIB / MAX_CHUNK_SIZE as usize;
    for kill in 1..=4 {
        let sent = |seen: &Seen| seen.parts_sent >= parts * kill / 6;
        seen.wait_for(sent).await.unwrap();
        let failures = seen.borrow().failures;
        drop(node);
        // This fails if the upload was already over.
        seen.wait_for(|seen| seen.failures > failures)
            .await
            .unwrap();
        node = Node::start(&data_dir);
        port.store(node.port, Ordering::Relaxed);
    }
    let video = uploading.await.unwrap().unwrap();
    assert_eq!(video.size, (mebibytes * MIB) as u64);
    drop(node);

    let node = Node::start(&data_dir);
    let path = format!("/v1/videos/{}/original", video.id);
    let (response, connection) = node.exchange(Method::GET, &path, "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let (mut offset, mut expected) = (0, Vec::new());
    while let Some(frame) = body.frame().await {
        let data = frame.unwrap().into_data().unwrap();
        expected.resize(data.len(), 0);
        file.read_at(offset, &mut expected).unwrap();
        assert!(data == expected);
        offset += data.len() as u64;
    }
    assert_eq!(offset, file.size().unwrap());
    connection.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn one_put_survives_several_kills() {
    put_through_kills(64).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "writes 2 GiB. Run it by hand, with --release"]
async fn one_put_of_a_gibibyte_survives_several_kills() {
    put_through_kills(1024).await;
}
