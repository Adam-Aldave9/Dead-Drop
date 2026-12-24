//! Runs the real `reeld` program.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    io::{self, BufRead, BufReader, Read},
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    process::{Child, ChildStdout, Command, ExitStatus, Stdio},
    sync::{
        Arc,
        atomic::{AtomicU16, AtomicUsize, Ordering},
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
    api::{ClusterStatus, CommitUpload, MissingParts, OpenedUpload, StoredPart, VideoInfo},
};
use tempfile::TempDir;
use tokio::{sync::watch, task::JoinHandle};

const LIMIT: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(20);
const NODES: usize = 3;
const MIB: usize = 1024 * 1024;

/// Killed without warning when it is dropped.
struct Node {
    process: Child,
    port: u16,
    /// Kept open, because the node goes on logging.
    log: BufReader<ChildStdout>,
}

/// The folders and addresses of three nodes, which can start and die one by one.
struct Cluster {
    folder: TempDir,
    grpc_addresses: Vec<SocketAddr>,
}

impl Cluster {
    async fn new() -> Self {
        let network = Env::real().network;
        let mut listeners = Vec::new();
        for _ in 0..NODES {
            let any = (Ipv4Addr::LOCALHOST, 0).into();
            listeners.push(network.listen(any).await.unwrap());
        }
        let addresses = listeners.iter().map(|listener| listener.local_addr());
        let cluster = Self {
            grpc_addresses: addresses.map(Result::unwrap).collect(),
            folder: tempfile::tempdir().unwrap(),
        };
        for node in 0..NODES {
            let folder = cluster.data_dir(node);
            Env::real().disk.create_dir(&folder).unwrap();
        }
        cluster
    }

    /// `node` counts from zero.
    fn data_dir(&self, node: usize) -> PathBuf {
        self.folder.path().join(format!("node-{}", node + 1))
    }

    fn start(&self, node: usize) -> Node {
        let addresses = (1..).zip(&self.grpc_addresses);
        let listed: Vec<_> = addresses.map(|(id, to)| format!("{id}={to}")).collect();
        let mut command = reeld(&(node + 1).to_string(), &listed.join(","));
        command
            .args(["--grpc-listen", &self.grpc_addresses[node].to_string()])
            .arg("--data-dir")
            .arg(self.data_dir(node));
        Node::start(command)
    }

    async fn start_all(&self) -> Vec<Node> {
        let nodes: Vec<_> = (0..NODES).map(|node| self.start(node)).collect();
        for node in &nodes {
            node.wait_for_cluster().await;
        }
        nodes
    }
}

fn reeld(node_id: &str, metadata_nodes: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_reeld"));
    command
        .args(["--listen", "127.0.0.1:0", "--capacity", "2000000000"])
        .args(["--node-id", node_id, "--metadata-nodes", metadata_nodes])
        .env_remove("RUST_LOG");
    command
}

impl Node {
    fn start(mut command: Command) -> Self {
        let mut process = command.stdout(Stdio::piped()).spawn().unwrap();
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
        Self { process, port, log }
    }

    /// Waits until this node finds a leader and all three nodes are on the map.
    async fn wait_for_cluster(&self) -> ClusterStatus {
        let env = Env::real();
        let waiting = async {
            loop {
                let (_, body) = self.send(Method::GET, "/v1/cluster", "").await;
                let status: ClusterStatus = serde_json::from_slice(&body).unwrap();
                if status.leader.is_some() && status.nodes.len() == NODES {
                    return status;
                }
                env.clock.sleep(POLL).await;
            }
        };
        env.timeout(LIMIT, waiting).await.unwrap()
    }

    /// Asks the node to stop. Returns how it ended and what it logged until then.
    fn stop(mut self) -> (ExitStatus, String) {
        let id = self.process.id().to_string();
        let asked = Command::new("kill").args(["-TERM", &id]).status();
        assert!(asked.unwrap().success());
        let mut log = String::new();
        self.log.read_to_string(&mut log).unwrap();
        (self.process.wait().unwrap(), log)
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
async fn an_upload_and_its_video_survive_kills_of_all_nodes() {
    let cluster = Cluster::new().await;
    let part_size = MAX_CHUNK_SIZE as usize;
    let data: Vec<u8> = (0..part_size as u32 + 1_000)
        .map(|n| (n % 251) as u8)
        .collect();
    let parts: Vec<_> = data.chunks(part_size).map(ChunkId::of).collect();

    let nodes = cluster.start_all().await;
    let (status, body) = nodes[0].send(Method::POST, "/v1/uploads", "").await;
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
    send_part(&nodes[0], 0).await;
    drop(nodes);

    let nodes = cluster.start_all().await;
    let commit = serde_json::to_vec(&CommitUpload {
        title: "Video".into(),
        media_type: "video/mp4".into(),
        parts: parts.clone(),
    });
    let commit = Bytes::from(commit.unwrap());
    let path = format!("{upload}/commit");
    let (status, body) = nodes[1].send(Method::POST, &path, commit.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let missing: MissingParts = serde_json::from_slice(&body).unwrap();
    assert_eq!(missing.missing, parts[1..]);
    send_part(&nodes[1], 1).await;
    let (status, body) = nodes[1].send(Method::POST, &path, commit).await;
    assert_eq!(status, StatusCode::OK);
    let video: VideoInfo = serde_json::from_slice(&body).unwrap();
    drop(nodes);

    let path = format!("/v1/videos/{}/original", video.id);
    for node in cluster.start_all().await {
        let (status, body) = node.send(Method::GET, &path, "").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body == data);
    }
}

#[tokio::test]
async fn a_leader_that_is_told_to_stop_hands_over_and_can_come_back() {
    let cluster = Cluster::new().await;
    let mut nodes = cluster.start_all().await;
    let leader = nodes[0].wait_for_cluster().await.leader.unwrap();
    let leader = leader.get() as usize - 1;
    let (status, log) = nodes.remove(leader).stop();
    assert!(status.success(), "{status}");
    assert!(log.contains("another node leads now"), "{log}");
    assert!(log.trim_end().ends_with("stopped"), "{log}");

    let next = nodes[0].wait_for_cluster().await.leader.unwrap();
    assert_ne!(next.get() as usize - 1, leader);
    let back = cluster.start(leader);
    assert_eq!(back.wait_for_cluster().await.leader, Some(next));
}

#[test]
fn a_wrong_list_of_nodes_is_refused() {
    let folder = tempfile::tempdir().unwrap();
    for (nodes, reason) in [
        ("1=a:1,1=b:1", "two metadata nodes have the number 1"),
        ("1=a:1,2=a:1", "two metadata nodes have the address a:1"),
        ("1=a:1,2=b:1", "node 3 is not one of the metadata nodes"),
        ("3=c:1", "need a node 1"),
        ("1=a:1,b:1", "\"b:1\" must look like 1=reeld-1:9000"),
    ] {
        let mut command = reeld("3", nodes);
        command.args(["--grpc-listen", "127.0.0.1:0", "--data-dir"]);
        let output = command.arg(folder.path()).output().unwrap();
        assert!(!output.status.success());
        let message = String::from_utf8(output.stderr).unwrap();
        assert!(message.contains(reason), "{message}");
    }
}

/// Leads to the nodes that run now, because each start gets a new port.
struct ToNodes {
    network: Arc<dyn Network>,
    /// The hosts `0`, `1` and `2` stand for these.
    ports: Arc<[AtomicU16; NODES]>,
    last_used: Arc<AtomicUsize>,
}

impl Network for ToNodes {
    fn listen(&self, address: SocketAddr) -> BoxFuture<'_, io::Result<Box<dyn Listener>>> {
        self.network.listen(address)
    }

    fn connect<'a>(&'a self, host: &'a str, _: u16) -> BoxFuture<'a, io::Result<Connection>> {
        let node: usize = host.parse().unwrap();
        self.last_used.store(node, Ordering::Relaxed);
        let port = self.ports[node].load(Ordering::Relaxed);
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

    let cluster = Cluster::new().await;
    let mut nodes = cluster.start_all().await;
    let ports = [0, 1, 2].map(|node: usize| AtomicU16::new(nodes[node].port));
    let (ports, last_used) = (Arc::new(ports), Arc::new(AtomicUsize::new(0)));
    let (report, mut seen) = watch::channel(Seen::default());
    env.network = Arc::new(ToNodes {
        network: env.network,
        ports: Arc::clone(&ports),
        last_used: Arc::clone(&last_used),
    });
    let uploading = tokio::spawn(async move {
        let gateways = "http://0,http://1,http://2".parse().unwrap();
        let note = move |progress: Progress<'_>| {
            report.send_modify(|seen| match progress {
                Progress::Read { .. } => {}
                Progress::Sent { parts, .. } => seen.parts_sent = parts,
                Progress::Waiting(_) => seen.failures += 1,
            });
        };
        reel_cli::put(env, gateways, &path, note).await
    });

    let parts = mebibytes * MIB / MAX_CHUNK_SIZE as usize;
    for kill in 1..=4 {
        let sent = |seen: &Seen| seen.parts_sent >= parts * kill / 6;
        seen.wait_for(sent).await.unwrap();
        let failures = seen.borrow().failures;
        let node = last_used.load(Ordering::Relaxed);
        nodes[node].process.kill().unwrap();
        // This fails if the upload was already over.
        seen.wait_for(|seen| seen.failures > failures)
            .await
            .unwrap();
        nodes[node] = cluster.start(node);
        ports[node].store(nodes[node].port, Ordering::Relaxed);
    }
    let video = uploading.await.unwrap().unwrap().video;
    assert_eq!(video.size, (mebibytes * MIB) as u64);
    drop(nodes);

    let node = &cluster.start_all().await[0];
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
#[ignore = "writes 4 GiB. Run it by hand, with --release"]
async fn one_put_of_a_gibibyte_survives_several_kills() {
    put_through_kills(1024).await;
}
