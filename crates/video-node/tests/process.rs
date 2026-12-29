//! Runs the real `video-node` program.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    collections::BTreeMap,
    fs,
    io::{self, BufRead, BufReader, Read},
    net::{Ipv4Addr, SocketAddr},
    ops::Range,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Child, ChildStdout, Command, ExitStatus, Stdio},
    sync::{
        Arc, LazyLock,
        atomic::{AtomicBool, AtomicU16, Ordering},
    },
    time::Duration,
};

use broker::Broker;
use futures_util::future;
use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    client::conn::http1,
    header::{ETAG, HeaderValue, IF_RANGE},
};
use hyper_util::rt::TokioIo;
use tempfile::TempDir;
use tokio::{
    sync::{Mutex, watch},
    task::JoinHandle,
};
use video_cli::Progress;
use video_env::{BoxFuture, Connection, Env, File, Listener, Network};
use video_events::KafkaLog;
use video_types::{
    ChunkId, ClusterEvent, Event, EventLog, FFMPEG_VERSION, Logged, MAX_CHUNK_SIZE, NodeId, Offset,
    OwnerKey, Partition, PlaybackEvent, Quality, SessionId, Topic, VideoEvent, VideoId,
    api::{
        ClusterStatus, CommitUpload, Health, HotVideoViewers, Limits, MissingParts, NODE_HEADER,
        OWNER_HEADER, OpenedUpload, PlaybackReport, PlayerEvent, ProcessingState, ProcessingStatus,
        SESSION_HEADER, StoredPart, Timeline, TimelineEvent, VideoAnalytics, VideoDetails,
        VideoInfo,
    },
};

#[path = "../../video-events/tests/contract/broker.rs"]
mod broker;

const LIMIT: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(20);
const NODES: usize = 3;
/// The system never picks one of these by itself, so nothing takes the port of a node that is down.
const PORTS: Range<u16> = 20_000..30_000;
/// In milliseconds.
const DAY: u64 = 24 * 60 * 60 * 1000;
const MIB: usize = 1024 * 1024;
/// How fast a viewer plays, which makes 40 Mbit/s.
const BYTES_PER_SECOND: u32 = 5_000_000;
/// A viewer gives up a connection after this long without data, as the web page's proxy does.
const LONGEST_SILENCE: Duration = Duration::from_secs(3);
/// The outline's player buffer. A video that gets no data for longer than this stops.
const PLAYER_BUFFER: Duration = Duration::from_secs(12);
/// What a node may need without open streams. Docker gives it 20 seconds.
const TIME_TO_STOP: Duration = Duration::from_secs(8);
const TIME_TO_ELECT: Duration = Duration::from_secs(3);
/// How long a killed node stays away once the others have a leader.
const TIME_AWAY: Duration = Duration::from_secs(3);

/// Killed without warning when it is dropped.
struct Node {
    process: Child,
    port: u16,
    admin_port: u16,
    /// Kept open, because the node goes on logging.
    log: BufReader<ChildStdout>,
}

struct KilledOnDrop(Child);

impl Drop for KilledOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The folders and addresses of three nodes, which can start and die one by one.
struct Cluster {
    folder: TempDir,
    grpc_addresses: Vec<SocketAddr>,
}

impl Cluster {
    async fn new() -> Self {
        let mut grpc_addresses = Vec::new();
        for _ in 0..NODES {
            grpc_addresses.push(free_address().await);
        }
        let cluster = Self {
            grpc_addresses,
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
        self.start_with(node, &[])
    }

    fn start_with(&self, node: usize, settings: &[&str]) -> Node {
        let mut command = video_node(&(node + 1).to_string(), &self.metadata_nodes());
        command
            .args(["--grpc-listen", &self.grpc_addresses[node].to_string()])
            .arg("--data-dir")
            .arg(self.data_dir(node))
            .args(settings);
        Node::start(command)
    }

    fn metadata_nodes(&self) -> String {
        let addresses = (1..).zip(&self.grpc_addresses);
        let listed: Vec<_> = addresses.map(|(id, to)| format!("{id}={to}")).collect();
        listed.join(",")
    }

    /// A node without metadata, and its address.
    async fn fourth(&self, data_dir: &Path) -> (Command, String) {
        let address = free_address().await.to_string();
        let mut fourth = video_node("4", &self.metadata_nodes());
        fourth.args(["--grpc-listen", &address, "--address", &address]);
        fourth.arg("--data-dir").arg(data_dir);
        (fourth, address)
    }

    async fn start_all(&self) -> Vec<Node> {
        let nodes: Vec<_> = (0..NODES).map(|node| self.start(node)).collect();
        for node in &nodes {
            node.wait_for_cluster().await;
        }
        nodes
    }
}

/// Each call returns another one, so that tests which run together do not share any. It only tries
/// to connect: a node that starts at the same moment could inherit a listener and keep the port.
async fn free_address() -> SocketAddr {
    static NEXT: LazyLock<AtomicU16> =
        LazyLock::new(|| AtomicU16::new(u16::from_le_bytes(Env::real().random_bytes())));
    let network = Env::real().network;
    for _ in PORTS {
        let place = NEXT.fetch_add(1, Ordering::Relaxed) % (PORTS.end - PORTS.start);
        let port = PORTS.start + place;
        if network.connect("127.0.0.1", port).await.is_err() {
            return (Ipv4Addr::LOCALHOST, port).into();
        }
    }
    panic!("no port is free");
}

fn video_node(node_id: &str, metadata_nodes: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_video-node"));
    command
        .args(["--listen", "127.0.0.1:0", "--admin-listen", "127.0.0.1:0"])
        .args(["--capacity", "2000000000"])
        .args(["--node-id", node_id, "--metadata-nodes", metadata_nodes])
        .env_remove("RUST_LOG");
    command
}

impl Node {
    fn start(mut command: Command) -> Self {
        let mut process = command.stdout(Stdio::piped()).spawn().unwrap();
        let mut log = BufReader::new(process.stdout.take().unwrap());
        let mut port_after = |text: &str| {
            let mut lines = log.by_ref().lines();
            let port = lines.find_map(|line| {
                let line = line.unwrap();
                let (_, port) = line.split_once(text)?;
                Some(port.parse().unwrap())
            });
            port.unwrap()
        };
        let admin_port = port_after("listening for the admin address=127.0.0.1:");
        let port = port_after("listening address=127.0.0.1:");
        Self {
            process,
            port,
            admin_port,
            log,
        }
    }

    fn public(&self) -> Site {
        Site { port: self.port }
    }

    fn admin(&self) -> Site {
        Site {
            port: self.admin_port,
        }
    }

    /// Waits until this node finds a leader and at least three nodes are on the map.
    async fn wait_for_cluster(&self) -> ClusterStatus {
        let env = Env::real();
        let waiting = async {
            loop {
                let body = self.admin().body("/v1/cluster").await;
                let status: ClusterStatus = serde_json::from_slice(&body).unwrap();
                if status.leader.is_some() && status.nodes.len() >= NODES {
                    return status;
                }
                env.clock.sleep(POLL).await;
            }
        };
        env.timeout(LIMIT, waiting).await.unwrap()
    }

    async fn wait_for(&self, node: usize, health: Health) {
        let env = Env::real();
        let waiting = async {
            loop {
                let status = self.wait_for_cluster().await;
                if status.nodes[node].health == health {
                    return;
                }
                env.clock.sleep(POLL).await;
            }
        };
        env.timeout(LIMIT, waiting).await.unwrap();
    }

    async fn wait_for_chunks(&self, node: usize, count: u64) {
        let env = Env::real();
        let waiting = async {
            loop {
                let status = self.wait_for_cluster().await;
                let last = status.nodes[node].last_check_in;
                if last.is_some_and(|last| last.chunks == count) {
                    return;
                }
                env.clock.sleep(POLL).await;
            }
        };
        env.timeout(LIMIT, waiting).await.unwrap();
    }

    /// Returns once the process is gone, and with it the lock on its folder.
    fn kill(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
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
        self.public().send(method, path, body).await
    }

    async fn body(&self, path: &str) -> Bytes {
        self.public().body(path).await
    }

    async fn exchange(
        &self,
        method: Method,
        path: &str,
        body: impl Into<Bytes>,
    ) -> (Response<Incoming>, JoinHandle<hyper::Result<()>>) {
        self.public().exchange(method, path, body).await
    }

    async fn exchange_request(
        &self,
        request: Request<Full<Bytes>>,
    ) -> (Response<Incoming>, JoinHandle<hyper::Result<()>>) {
        self.public().exchange_request(request).await
    }
}

/// One of the two ports of a node.
struct Site {
    port: u16,
}

impl Site {
    /// Asks again while the node cannot answer yet, as every client has to. A node hears of a new
    /// cluster map up to a second after the leader.
    async fn send(
        &self,
        method: Method,
        path: &str,
        body: impl Into<Bytes>,
    ) -> (StatusCode, Bytes) {
        let (env, sent) = (Env::real(), body.into());
        let asking = async {
            loop {
                let exchange = self.exchange(method.clone(), path, sent.clone());
                let (response, connection) = exchange.await;
                let (head, body) = response.into_parts();
                let body = body.collect().await.unwrap().to_bytes();
                connection.await.unwrap().unwrap();
                if head.status != StatusCode::SERVICE_UNAVAILABLE {
                    return (head.status, body);
                }
                env.clock.sleep(POLL).await;
            }
        };
        env.timeout(LIMIT, asking).await.unwrap()
    }

    async fn body(&self, path: &str) -> Bytes {
        self.send(Method::GET, path, "").await.1
    }

    async fn exchange(
        &self,
        method: Method,
        path: &str,
        body: impl Into<Bytes>,
    ) -> (Response<Incoming>, JoinHandle<hyper::Result<()>>) {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "node")
            .header("content-type", "application/json")
            .body(Full::new(body.into()))
            .unwrap();
        self.exchange_request(request).await
    }

    async fn exchange_request(
        &self,
        request: Request<Full<Bytes>>,
    ) -> (Response<Incoming>, JoinHandle<hyper::Result<()>>) {
        let network = Env::real().network;
        let stream = network.connect("127.0.0.1", self.port).await.unwrap();
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await.unwrap();
        let connection = tokio::spawn(connection);
        (sender.send_request(request).await.unwrap(), connection)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.kill();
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
        name: "talk.mp4".into(),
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
    // All three have to live until the end, because some chunks may have only two copies.
    let nodes = cluster.start_all().await;
    for node in &nodes {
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

/// How long no upload has used each chunk, as a clean stop saves it.
fn saved_ages(data_dir: &Path) -> Option<BTreeMap<ChunkId, u64>> {
    let file = Env::real().disk.open(&data_dir.join("ages.json")).ok()?;
    let mut json = vec![0; file.size().unwrap() as usize];
    file.read_at(0, &mut json).unwrap();
    Some(serde_json::from_slice(&json).unwrap())
}

/// Changes the ages that a node saved when it stopped. Returns how many chunks it has.
fn make_a_day_older(data_dir: &Path) -> usize {
    let ages = saved_ages(data_dir).unwrap();
    let older: BTreeMap<_, _> = ages.into_keys().map(|chunk| (chunk, DAY)).collect();
    let (disk, path) = (Env::real().disk, data_dir.join("ages.json"));
    disk.remove_file(&path).unwrap();
    let file = disk.create_new(&path).unwrap();
    file.write_at(0, &serde_json::to_vec(&older).unwrap())
        .unwrap();
    older.len()
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_clean_stop_carries_the_ages_of_chunks_to_the_next_start() {
    let folder = tempfile::tempdir().unwrap();
    let (path, _) = create_file(folder.path(), 1);
    let cluster = Cluster::new().await;
    let mut nodes = cluster.start_all().await;
    let gateways = format!("http://127.0.0.1:{}", nodes[1].port);
    let uploaded = video_cli::put(Env::real(), gateways.parse().unwrap(), &path, |_| {}).await;
    uploaded.unwrap();
    // The last of the three copies can be written after the upload has finished.
    nodes[1].wait_for_chunks(0, 1).await;

    let data_dir = cluster.data_dir(0);
    let (status, log) = nodes.remove(0).stop();
    assert!(status.success(), "{log}");
    assert_eq!(make_a_day_older(&data_dir), 1);

    let node = cluster.start(0);
    node.wait_for_cluster().await;
    assert_eq!(saved_ages(&data_dir), None);
    let (status, log) = node.stop();
    assert!(status.success(), "{log}");
    assert!(
        saved_ages(&data_dir)
            .unwrap()
            .into_values()
            .all(|age| age >= DAY)
    );

    let mut node = cluster.start(0);
    node.wait_for_cluster().await;
    node.kill();
    assert_eq!(saved_ages(&data_dir), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_deletes_the_chunks_of_a_deleted_video_unless_it_is_told_to_keep_them() {
    let cluster = Cluster::new().await;
    let mut nodes = cluster.start_all().await;
    let mut videos = Vec::new();
    for mebibytes in [1, 2] {
        let folder = tempfile::tempdir().unwrap();
        let (path, _) = create_file(folder.path(), mebibytes);
        let gateway = format!("http://127.0.0.1:{}", nodes[2].port);
        let uploaded = video_cli::put(Env::real(), gateway.parse().unwrap(), &path, |_| {}).await;
        videos.push(uploaded.unwrap().video.id);
    }
    for node in [0, 1] {
        nodes[2].wait_for_chunks(node, 2).await;
    }
    let deleted = format!("/v1/videos/{}", videos[0]);
    let (status, _) = nodes[2].admin().send(Method::DELETE, &deleted, "").await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let other = nodes.pop().unwrap();
    for (node, stopping) in nodes.into_iter().enumerate() {
        let (status, log) = stopping.stop();
        assert!(status.success(), "{log}");
        assert_eq!(make_a_day_older(&cluster.data_dir(node)), 2);
    }
    // Both at once, because a node whose question for the list fails asks again 30 s later.
    let deleting = cluster.start(0);
    let mut reporting = cluster.start_with(1, &["--deletion", "report"]);
    other.wait_for_chunks(0, 1).await;
    let mut lines = reporting.log.by_ref().lines();
    assert!(lines.any(|line| {
        let line = line.unwrap();
        line.contains("this node could delete unneeded chunks chunks=1")
    }));
    other.wait_for_chunks(1, 2).await;

    let kept = format!("/v1/videos/{}/original", videos[1]);
    let (status, body) = deleting.send(Method::GET, &kept, "").await;
    assert_eq!((status, body.len()), (StatusCode::OK, 2 * MIB));
    let (_, log) = deleting.stop();
    assert!(log.contains("deleted unneeded chunks chunks=1"), "{log}");
}

/// The leader loses its disk. After that, each of the other two is down once.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_lost_its_disk_gets_its_place_back() {
    let folder = tempfile::tempdir().unwrap();
    let (path, _) = create_file(folder.path(), 10);
    let cluster = Cluster::new().await;
    let mut nodes = cluster.start_all().await;
    let put = async |port: u16| {
        let gateways = format!("http://127.0.0.1:{port}").parse().unwrap();
        let uploaded = video_cli::put(Env::real(), gateways, &path, |_| {}).await;
        format!("/v1/videos/{}/original", uploaded.unwrap().video.id)
    };
    let mut videos = vec![put(nodes[0].port).await];

    let lost = nodes[0].wait_for_cluster().await.leader.unwrap();
    let lost = lost.get() as usize - 1;
    let others = [(lost + 1) % NODES, (lost + 2) % NODES];
    nodes[lost].kill();
    nodes[others[0]].wait_for(lost, Health::NotResponding).await;
    let disk = Env::real().disk;
    let data_dir = cluster.data_dir(lost);
    disk.rename(&data_dir, &data_dir.with_extension("lost"))
        .unwrap();
    disk.create_dir(&data_dir).unwrap();
    nodes[lost] = cluster.start(lost);
    // The leader takes no note of a check-in before the node is back on the map.
    nodes[others[0]].wait_for(lost, Health::Responding).await;

    for down in others {
        nodes[down].kill();
        videos.push(put(nodes[lost].port).await);
        for video in &videos {
            let (status, body) = nodes[lost].send(Method::GET, video, "").await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body.len(), 10 * MIB);
        }
        nodes[down] = cluster.start(down);
        nodes[lost].wait_for(down, Health::Responding).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_has_to_be_small_enough_and_belongs_to_its_uploader() {
    let folder = tempfile::tempdir().unwrap();
    let files = [5, 6].map(|mebibytes| {
        let folder = folder.path().join(mebibytes.to_string());
        Env::real().disk.create_dir(&folder).unwrap();
        create_file(&folder, mebibytes).0
    });
    let cluster = Cluster::new().await;
    let limit = 5 * MIB;
    let settings = ["--max-file-size", &limit.to_string()];
    let nodes: Vec<_> = (0..NODES)
        .map(|node| cluster.start_with(node, &settings))
        .collect();
    let node = &nodes[0];
    node.wait_for_cluster().await;
    let limits: Limits = serde_json::from_slice(&node.body("/v1/limits").await).unwrap();
    assert_eq!(limits.largest_file, limit as u64);

    let gateway: video_cli::Gateways = format!("http://127.0.0.1:{}", node.port).parse().unwrap();
    let put = async |file: &Path| video_cli::put(Env::real(), gateway.clone(), file, |_| {}).await;
    let refused = put(&files[1]).await.unwrap_err().to_string();
    assert!(refused.contains("at most 5242880 bytes"), "{refused}");
    let uploaded = put(&files[0]).await.unwrap();

    let path = format!("/v1/videos/{}", uploaded.video.id);
    let delete = async |key: OwnerKey| {
        let request = Request::delete(&path)
            .header("host", "node")
            .header(OWNER_HEADER, key.to_string());
        let request = request.body(Full::default()).unwrap();
        let (response, connection) = nodes[1].exchange_request(request).await;
        connection.abort();
        response.status()
    };
    let other = OwnerKey::from_bytes([1; 16]);
    assert_eq!(delete(other).await, StatusCode::FORBIDDEN);
    assert_eq!(delete(uploaded.key).await, StatusCode::NO_CONTENT);
}

#[test]
fn a_wrong_list_of_nodes_is_refused() {
    let folder = tempfile::tempdir().unwrap();
    for (nodes, reason) in [
        ("1=a:1,1=b:1", "two metadata nodes have the number 1"),
        ("1=a:1,2=a:1", "two metadata nodes have the address a:1"),
        ("1=a:1,2=b:1", "node 3 is not one of the metadata nodes"),
        ("3=c:1", "need a node 1"),
        ("1=a:1,b:1", "\"b:1\" must look like 1=node-1:9000"),
    ] {
        let mut command = video_node("3", nodes);
        command.args(["--grpc-listen", "127.0.0.1:0", "--data-dir"]);
        let output = command.arg(folder.path()).output().unwrap();
        assert!(!output.status.success());
        let message = String::from_utf8(output.stderr).unwrap();
        assert!(message.contains(reason), "{message}");
    }
}

#[test]
fn settings_that_do_not_fit_together_are_refused() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path().to_str().unwrap();
    let storage = ["--node-id", "1", "--data-dir", folder, "--capacity", "1000"];
    let with = |more: &[&'static str]| [&storage, more].concat();
    let counting = ["--count-events", "--kafka", "a:1", "--data-dir", folder];
    let with_kafka = |more: &[&'static str]| [&counting, more].concat();
    for (settings, reason) in [
        (with(&["--address", "b:1"]), "node 1 is a:1 on the list"),
        (with(&["--suspect-after", "1"]), "can be suspected after 2s"),
        (with(&["--down-after", "5"]), "marked Down only after that"),
        (
            with(&["--deletion", "on"]),
            "possible values: off, report, delete",
        ),
        (with(&["--failure-domain", ""]), "a value is required"),
        (with(&["--kafka", ""]), "a value is required"),
        (
            with(&["--divide-garbage-limits", "0"]),
            "--divide-garbage-limits <NUMBER>",
        ),
        (
            with(&["--web-dir", "/missing"]),
            "cannot use the web page in /missing",
        ),
        (vec!["--node-id", "1"], "--data-dir <DATA_DIR>"),
        (vec!["--capacity", "1000"], "--node-id <NUMBER>"),
        (vec!["--address", "a:1"], "--node-id <NUMBER>"),
        (with(&["--worker"]), "a worker has no number"),
        (vec!["--worker"], "a worker needs a data folder"),
        (with(&["--count-events"]), "does nothing else"),
        (vec!["--count-events", "--worker"], "does nothing else"),
        (
            vec!["--count-events", "--data-dir", folder],
            "a node that counts events needs Kafka",
        ),
        (
            vec!["--count-events", "--kafka", "a:1"],
            "a node that counts events needs a data folder",
        ),
        (
            with_kafka(&["--quiet-viewers", "51"]),
            "a video that has just turned hot would be quiet",
        ),
        (with_kafka(&["--hot-windows", "0"]), "no window would count"),
        (
            vec!["--count-events", "--kafka", "a:1", "--data-dir", "/missing"],
            "cannot keep the counts in /missing",
        ),
        (
            with(&["--analytics", "nowhere"]),
            "a node's address must look like 10.0.0.1:9000, not \"nowhere\"",
        ),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_video-node"));
        command.args(["--listen", "127.0.0.1:0", "--admin-listen", "127.0.0.1:0"]);
        command.args(["--grpc-listen", "127.0.0.1:0"]);
        command.args(["--metadata-nodes", "1=a:1"]).args(settings);
        let output = command.output().unwrap();
        assert!(!output.status.success());
        let message = String::from_utf8(output.stderr).unwrap();
        assert!(message.contains(reason), "{message}");
    }
}

#[tokio::test]
async fn a_node_without_metadata_and_a_gateway_join_a_cluster() {
    let cluster = Cluster::new().await;
    let nodes = cluster.start_all().await;
    let folder = tempfile::tempdir().unwrap();
    let (fourth, address) = cluster.fourth(folder.path()).await;
    let mut gateway = Command::new(env!("CARGO_BIN_EXE_video-node"));
    gateway.args(["--listen", "127.0.0.1:0", "--admin-listen", "127.0.0.1:0"]);
    gateway.args(["--metadata-nodes", &cluster.metadata_nodes()]);
    // The container image sets this for every node.
    gateway.env("VIDEO_DATA_DIR", "/missing");
    gateway.env_remove("RUST_LOG");
    let (fourth, gateway) = (Node::start(fourth), Node::start(gateway));

    let env = Env::real();
    let joined = async {
        loop {
            let body = gateway.admin().body("/v1/cluster").await;
            let status: ClusterStatus = serde_json::from_slice(&body).unwrap();
            if let Some(last) = status.nodes.get(NODES) {
                return (last.address.clone(), status.nodes.len());
            }
            env.clock.sleep(POLL).await;
        }
    };
    let joined = env.timeout(LIMIT, joined).await.unwrap();
    assert_eq!(joined, (address, NODES + 1));
    let (created, _) = fourth.send(Method::POST, "/v1/uploads", "").await;
    assert_eq!(created, StatusCode::CREATED);
    for node in [gateway, fourth].into_iter().chain(nodes) {
        let (status, log) = node.stop();
        assert!(status.success(), "{log}");
    }
    assert_eq!(saved_ages(folder.path()), Some(BTreeMap::new()));
}

#[tokio::test(flavor = "multi_thread")]
async fn no_two_copies_share_a_failure_domain() {
    let folder = tempfile::tempdir().unwrap();
    let (path, _) = create_file(folder.path(), 40);
    let cluster = Cluster::new().await;
    let domains = ["a", "a", "b"].into_iter().enumerate();
    let nodes: Vec<_> = domains
        .map(|(node, domain)| cluster.start_with(node, &["--failure-domain", domain]))
        .collect();
    let data_dir = tempfile::tempdir().unwrap();
    let (mut fourth, _) = cluster.fourth(data_dir.path()).await;
    fourth.args(["--failure-domain", "c"]);
    let fourth = Node::start(fourth);
    let env = Env::real();
    let joined = async {
        while fourth.wait_for_cluster().await.nodes.len() <= NODES {
            env.clock.sleep(POLL).await;
        }
    };
    env.timeout(LIMIT, joined).await.unwrap();

    let gateway = format!("http://127.0.0.1:{}", fourth.port);
    let uploaded = video_cli::put(env, gateway.parse().unwrap(), &path, |_| {}).await;
    uploaded.unwrap();
    for alone in [2, 3] {
        nodes[0].wait_for_chunks(alone, 10).await;
    }
    let status = nodes[0].wait_for_cluster().await;
    let chunks = |node: usize| status.nodes[node].last_check_in.unwrap().chunks;
    assert!(chunks(0) + chunks(1) <= 10, "{status:?}");
}

#[tokio::test]
async fn a_node_is_ready_once_it_has_the_current_map() {
    let cluster = Cluster::new().await;
    let status = async |node: &Node| {
        let (response, _) = node.exchange(Method::GET, "/readyz", "").await;
        response.status()
    };
    let first = cluster.start(0);
    assert_eq!(status(&first).await, StatusCode::SERVICE_UNAVAILABLE);

    let others = [cluster.start(1), cluster.start(2)];
    first.wait_for_cluster().await;
    let (ready, _) = first.send(Method::GET, "/readyz", "").await;
    assert_eq!(ready, StatusCode::OK);

    // Videos still play without a leader.
    drop(others);
    let env = Env::real();
    let alone = async {
        loop {
            let body = first.admin().body("/v1/cluster").await;
            let cluster: ClusterStatus = serde_json::from_slice(&body).unwrap();
            if cluster.leader.is_none() {
                return;
            }
            env.clock.sleep(POLL).await;
        }
    };
    env.timeout(LIMIT, alone).await.unwrap();
    assert_eq!(status(&first).await, StatusCode::OK);
}

#[tokio::test]
async fn a_node_serves_the_web_page_beside_its_api() {
    let page = tempfile::tempdir().unwrap();
    let disk = Env::real().disk;
    let assets = page.path().join("assets");
    disk.create_dir(&assets).unwrap();
    for (path, text) in [
        (page.path().join("index.html"), "<h1>Videos</h1>"),
        (assets.join("index-1a2b.js"), "start()"),
        (page.path().join("icon.svg"), "<svg/>"),
    ] {
        let file = disk.create_new(&path).unwrap();
        file.write_at(0, text.as_bytes()).unwrap();
    }
    let cluster = Cluster::new().await;
    let node = cluster.start_with(0, &["--web-dir", page.path().to_str().unwrap()]);

    let html = "text/html; charset=utf-8";
    let script = "text/javascript; charset=utf-8";
    let picture = "image/svg+xml";
    let forever = "public, max-age=31536000, immutable";
    for (path, media_type, lifetime, text) in [
        ("/", html, "no-cache", "<h1>Videos</h1>"),
        ("/index.html", html, "no-cache", "<h1>Videos</h1>"),
        (
            "/f/00112233445566778899aabbccddeeff",
            html,
            "no-cache",
            "<h1>Videos</h1>",
        ),
        ("/f/mistyped/link.", html, "no-cache", "<h1>Videos</h1>"),
        ("/icon.svg", picture, "no-cache", "<svg/>"),
        ("/assets/index-1a2b.js", script, forever, "start()"),
    ] {
        let (response, _) = node.exchange(Method::GET, path, "").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["content-type"], media_type);
        assert_eq!(response.headers()["cache-control"], lifetime);
        let secret = [
            ("referrer-policy", "no-referrer"),
            ("x-robots-tag", "noindex"),
        ];
        for (name, value) in secret {
            let sent = response.headers().get(name);
            assert_eq!(
                sent.is_some_and(|sent| sent == value),
                media_type == html,
                "{path}"
            );
        }
        assert_eq!(
            response.into_body().collect().await.unwrap().to_bytes(),
            text
        );
    }
    let (response, _) = node.admin().exchange(Method::GET, "/admin", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    for (method, path, expected) in [
        (Method::GET, "/admin", StatusCode::NOT_FOUND),
        (Method::HEAD, "/", StatusCode::OK),
        (Method::POST, "/", StatusCode::METHOD_NOT_ALLOWED),
        (Method::DELETE, "/f/1", StatusCode::METHOD_NOT_ALLOWED),
        (Method::GET, "/f", StatusCode::NOT_FOUND),
        (Method::GET, "/assets/", StatusCode::NOT_FOUND),
        (Method::GET, "/../index.html", StatusCode::NOT_FOUND),
        (Method::GET, "/v1/nothing", StatusCode::NOT_FOUND),
        (Method::POST, "/readyz", StatusCode::METHOD_NOT_ALLOWED),
    ] {
        let (status, _) = node.send(method, path, "").await;
        assert_eq!(status, expected, "{path}");
    }
}

/// Scripts that take the place of FFmpeg and of `prlimit`, which only Linux has. They get no other
/// programs than those of the system.
struct Tools(TempDir);

impl Tools {
    /// `probe` is what ffprobe does with a file.
    fn new(version: &str, probe: &str) -> Self {
        let tools = Self(tempfile::tempdir().unwrap());
        tools.add(
            "prlimit",
            "while [ \"$1\" != -- ]; do shift; done; shift; exec \"$@\"",
        );
        let answer =
            |tool| format!("[ \"$1\" = -version ] && echo {tool} version {version} && exit");
        tools.add("ffmpeg", &answer("ffmpeg"));
        tools.add("ffprobe", &format!("{}\n{probe}", answer("ffprobe")));
        tools
    }

    fn add(&self, name: &str, script: &str) {
        let path = self.0.path().join(name);
        let file = Env::real().disk.create_new(&path).unwrap();
        let script = format!("#!/bin/sh\n{script}\n");
        file.write_at(0, script.as_bytes()).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn worker(&self, metadata_nodes: &str, data_dir: &Path) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_video-node"));
        command
            .args(["--metadata-nodes", metadata_nodes, "--data-dir"])
            .arg(data_dir)
            .env("VIDEO_WORKER", "true")
            .env("PATH", format!("{}:/bin", self.0.path().display()))
            .env_remove("RUST_LOG");
        command
    }
}

#[test]
fn a_worker_does_not_start_without_the_right_ffmpeg() {
    let folder = tempfile::tempdir().unwrap();
    let missing = Tools::new(FFMPEG_VERSION, "");
    let ffmpeg = missing.0.path().join("ffmpeg");
    Env::real().disk.remove_file(&ffmpeg).unwrap();
    for (tools, reason) in [
        (missing, "cannot find out the version of ffmpeg"),
        (Tools::new("6.0", ""), "ffmpeg has version \"6.0\""),
    ] {
        let mut worker = tools.worker("1=a:1", folder.path());
        let output = worker.env("PATH", tools.0.path()).output().unwrap();
        assert!(!output.status.success());
        let message = String::from_utf8(output.stderr).unwrap();
        let needed = format!("a worker needs FFmpeg {FFMPEG_VERSION}");
        assert!(message.contains(&needed), "{message}");
        assert!(message.contains(reason), "{message}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_is_told_to_stop_gives_its_job_to_the_next_one() {
    let env = Env::real();
    let cluster = Cluster::new().await;
    let folder = tempfile::tempdir().unwrap();
    // It starts before there is a cluster, and never ends its first job by itself.
    let slow = Tools::new(FFMPEG_VERSION, "echo > \"${0%/*}/started\"; exec sleep 600");
    let started = slow.0.path().join("started");
    let mut slow = slow.worker(&cluster.metadata_nodes(), folder.path());
    let mut slow = slow.stdout(Stdio::piped()).spawn().unwrap();
    let log = BufReader::new(slow.stdout.take().unwrap());
    let slow = Node {
        process: slow,
        port: 0,
        admin_port: 0,
        log,
    };
    let nodes = cluster.start_all().await;
    let (path, _) = create_file(folder.path(), 1);
    let gateway = format!("http://127.0.0.1:{}", nodes[0].port);
    let uploaded = video_cli::put(env.clone(), gateway.parse().unwrap(), &path, |_| {}).await;
    let video = format!("/v1/videos/{}", uploaded.unwrap().video.id);
    let waiting = async {
        while !started.exists() {
            env.clock.sleep(POLL).await;
        }
    };
    env.timeout(LIMIT, waiting).await.unwrap();

    let (status, log) = slow.stop();
    assert!(status.success(), "{status}");
    assert!(log.contains("reported a job"), "{log}");
    assert!(log.trim_end().ends_with("stopped"), "{log}");

    // The leader would take the job from a silent worker only after 30 seconds.
    let strict = "echo Invalid data found when processing input >&2; exit 1";
    let strict = Tools::new(FFMPEG_VERSION, strict);
    let mut strict = strict.worker(&cluster.metadata_nodes(), folder.path());
    let strict = strict.stdout(Stdio::null()).spawn().unwrap();
    let _strict = KilledOnDrop(strict);
    let waiting = async {
        loop {
            let (_, body) = nodes[0].send(Method::GET, &video, "").await;
            let details: VideoDetails = serde_json::from_slice(&body).unwrap();
            if let Some(ProcessingStatus {
                state: ProcessingState::Refused,
                problem,
                ..
            }) = details.processing
            {
                return problem.unwrap();
            }
            env.clock.sleep(POLL).await;
        }
    };
    let problem = env.timeout(LIMIT, waiting).await.unwrap();
    assert!(problem.contains("Invalid data found"), "{problem}");
    assert_eq!(nodes[0].wait_for_cluster().await.nodes.len(), NODES);
}

#[tokio::test]
async fn nodes_whose_kafka_is_away_start_work_and_stop_as_usual() {
    let env = Env::real();
    let cluster = Cluster::new().await;
    let nobody = free_address().await.to_string();
    let start = |node| cluster.start_with(node, &["--kafka", &nobody]);
    let nodes: Vec<_> = (0..NODES).map(start).collect();
    for node in &nodes {
        node.wait_for_cluster().await;
        let (ready, _) = node.send(Method::GET, "/readyz", "").await;
        assert_eq!(ready, StatusCode::OK);
        let (created, _) = node.send(Method::POST, "/v1/uploads", "").await;
        assert_eq!(created, StatusCode::CREATED);
    }
    let folder = tempfile::tempdir().unwrap();
    let (path, file) = create_file(folder.path(), 5);
    let mut expected = vec![0; 5 * MIB];
    file.read_at(0, &mut expected).unwrap();
    let gateway = format!("http://127.0.0.1:{}", nodes[0].port);
    let uploaded = video_cli::put(env.clone(), gateway.parse().unwrap(), &path, |_| {}).await;
    let download = format!("/v1/videos/{}/download", uploaded.unwrap().video.id);
    for node in &nodes {
        let (status, body) = node.send(Method::GET, &download, "").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body == expected);
    }
    for node in nodes {
        let start = env.clock.instant();
        let (status, log) = node.stop();
        let took = env.clock.instant() - start;
        println!("stopped after {took:?}");
        assert!(status.success(), "{log}");
        assert!(log.contains("sending events to Kafka"), "{log}");
        assert!(log.trim_end().ends_with("stopped"), "{log}");
        assert!(took < TIME_TO_STOP, "{took:?}");
    }
}

/// Its counts stay in `folder`.
fn count_events(cluster: &Cluster, listen: &str, kafka: &str, folder: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_video-node"));
    command
        .args([
            "--count-events",
            "--metadata-nodes",
            &cluster.metadata_nodes(),
        ])
        .args(["--grpc-listen", listen, "--kafka", kafka, "--data-dir"])
        .arg(folder)
        .env_remove("RUST_LOG");
    command
}

#[tokio::test(flavor = "multi_thread")]
async fn an_analytics_node_answers_gateways_even_without_kafka() {
    let env = Env::real();
    let cluster = Cluster::new().await;
    let analytics = free_address().await.to_string();
    let nobody = free_address().await.to_string();
    let start = |node| cluster.start_with(node, &["--analytics", &analytics]);
    let nodes: Vec<_> = (0..NODES).map(start).collect();
    for node in &nodes {
        node.wait_for_cluster().await;
        let (ready, _) = node.send(Method::GET, "/readyz", "").await;
        assert_eq!(ready, StatusCode::OK);
    }
    let ask = async |path: &str| {
        let admin = nodes[1].admin();
        let (response, _connection) = admin.exchange(Method::GET, path, "").await;
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    };
    const AWAY: &str = "the analytics node does not answer";
    const EVENTS: &str = "/v1/cluster/events";
    const VIEWERS: &str = "/v1/cluster/viewers";
    for path in [EVENTS, VIEWERS] {
        let (status, body) = ask(path).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains(AWAY), "{body}");
    }

    let folder = tempfile::tempdir().unwrap();
    let mut counting = count_events(&cluster, &analytics, &nobody, folder.path());
    let mut process = counting.stdout(Stdio::piped()).spawn().unwrap();
    let log = BufReader::new(process.stdout.take().unwrap());
    let counting = Node {
        process,
        port: 0,
        admin_port: 0,
        log,
    };
    let answered = async {
        while ask(EVENTS).await.0 != StatusCode::OK {
            env.clock.sleep(POLL).await;
        }
    };
    env.timeout(LIMIT, answered).await.unwrap();
    assert_eq!(
        ask(EVENTS).await,
        (StatusCode::OK, r#"{"events":[]}"#.into())
    );
    let (status, body) = ask(VIEWERS).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("no current numbers"), "{body}");
    let unknown = format!("/v1/videos/{}/analytics", "0".repeat(32));
    assert_eq!(ask(&unknown).await.0, StatusCode::NOT_FOUND);

    let second = count_events(&cluster, "127.0.0.1:0", &nobody, folder.path());
    let refused = { second }.output().unwrap();
    assert!(!refused.status.success());
    let reason = String::from_utf8(refused.stderr).unwrap();
    assert!(
        reason.contains("another analytics node is using the folder"),
        "{reason}"
    );

    let start = env.clock.instant();
    let (status, log) = counting.stop();
    let took = env.clock.instant() - start;
    println!("stopped after {took:?}");
    assert!(status.success(), "{log}");
    assert!(log.contains("listening for gateways"), "{log}");
    assert!(log.trim_end().ends_with("stopped"), "{log}");
    assert!(took < TIME_TO_STOP, "{took:?}");
    let (status, body) = ask(EVENTS).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains(AWAY), "{body}");
}

/// The FFmpeg of this computer, under the version that a worker insists on.
fn any_ffmpeg() -> Tools {
    let tools = Tools::new(
        FFMPEG_VERSION,
        &format!("exec {} \"$@\"", path_of("ffprobe")),
    );
    let ffmpeg = tools.0.path().join("ffmpeg");
    Env::real().disk.remove_file(&ffmpeg).unwrap();
    let version = format!("[ \"$1\" = -version ] && echo ffmpeg version {FFMPEG_VERSION} && exit");
    let script = format!("{version}\nexec {} \"$@\"", path_of("ffmpeg"));
    tools.add("ffmpeg", &script);
    tools
}

fn path_of(program: &str) -> String {
    let found = Command::new("sh")
        .args(["-c", "command -v \"$1\"", "sh", program])
        .output()
        .unwrap();
    assert!(found.status.success(), "{program} is not installed");
    String::from_utf8(found.stdout).unwrap().trim().to_owned()
}

/// Three nodes with a video of 8 seconds that a viewer can stream, and a real Kafka.
struct Streaming {
    env: Env,
    broker: Broker,
    cluster: Cluster,
    nodes: Vec<Node>,
    video: VideoId,
    /// Where the segments of its lowest quality are.
    segments: String,
    quality: Quality,
}

impl Streaming {
    async fn start(settings: &[&str]) -> Self {
        let env = Env::real();
        let broker = Broker::create(&env).await;
        let cluster = Cluster::new().await;
        let settings = [&["--kafka", &broker.address], settings].concat();
        let start = |node| cluster.start_with(node, &settings);
        let nodes: Vec<_> = (0..NODES).map(start).collect();
        for node in &nodes {
            node.wait_for_cluster().await;
        }
        broker.start();

        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("video.mp4");
        let made = Command::new("ffmpeg")
            .args(["-v", "error", "-f", "lavfi"])
            .args(["-i", "testsrc=duration=8:size=640x360:rate=30"])
            .args(["-c:v", "libx264", "-pix_fmt", "yuv420p"])
            .arg(&path)
            .status();
        assert!(made.unwrap().success());
        let tools = any_ffmpeg();
        let mut worker = tools.worker(&cluster.metadata_nodes(), folder.path());
        let _worker = KilledOnDrop(worker.stdout(Stdio::null()).spawn().unwrap());
        let gateway = format!("http://127.0.0.1:{}", nodes[0].port);
        let uploaded = video_cli::put(env.clone(), gateway.parse().unwrap(), &path, |_| {}).await;
        let video = uploaded.unwrap().video.id;
        let processed = async {
            loop {
                let path = format!("/v1/videos/{video}");
                let details = nodes[0].body(&path).await;
                let details: VideoDetails = serde_json::from_slice(&details).unwrap();
                let status = details.processing.unwrap();
                assert_eq!(status.problem, None);
                if status.state == ProcessingState::Done {
                    return status.newest_version.unwrap();
                }
                env.clock.sleep(POLL).await;
            }
        };
        let version = env.timeout(LIMIT * 3, processed).await.unwrap();
        let quality = *version.qualities.first().unwrap();
        Self {
            segments: format!("/v1/videos/{video}/hls/{}/{quality}", version.number),
            env,
            broker,
            cluster,
            nodes,
            video,
            quality,
        }
    }

    /// Returns the node that had the segment.
    async fn watch(&self, segment: u32, session: Option<SessionId>) -> NodeId {
        let path = format!("{}/{segment}.m4s", self.segments);
        let mut request = Request::get(path).header("host", "node");
        if let Some(session) = session {
            request = request.header(SESSION_HEADER, session.to_string());
        }
        let request = request.body(Full::default()).unwrap();
        let (response, _connection) = self.nodes[1].exchange_request(request).await;
        assert_eq!(response.status(), StatusCode::OK);
        let node = response.headers()[NODE_HEADER].to_str().unwrap();
        NodeId::new(node.parse().unwrap())
    }

    /// Says that a page was opened and has played the segment.
    async fn report(&self, segment: u32, session: SessionId) {
        let events = vec![PlayerEvent::Start, PlayerEvent::Play { segment }];
        let report = serde_json::to_vec(&PlaybackReport { events }).unwrap();
        let request = Request::post(format!("/v1/videos/{}/events", self.video))
            .header("host", "node")
            .header("content-type", "application/json")
            .header(SESSION_HEADER, session.to_string())
            .body(Full::new(report.into()))
            .unwrap();
        let (response, _connection) = self.nodes[2].exchange_request(request).await;
        assert!(response.status().is_success());
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker and FFmpeg"]
async fn a_segment_that_a_viewer_is_sent_arrives_in_kafka() {
    let streaming = Streaming::start(&[]).await;
    let session = SessionId::from_bytes([7; 16]);
    streaming.watch(0, None).await;
    let node = streaming.watch(1, Some(session)).await;

    let env = &streaming.env;
    let log = Arc::new(KafkaLog::new(env.clone(), &streaming.broker.address).unwrap());
    let arrived = async {
        let partitions = loop {
            if let Ok(partitions) = log.partitions(Topic::PlaybackEvents).await {
                break partitions;
            }
            env.clock.sleep(POLL).await;
        };
        let read = |partition| log.read(Topic::PlaybackEvents, partition, Offset::default());
        let (records, ..) = future::select_all(partitions.into_iter().map(read)).await;
        records.unwrap()
    };
    let records = env.timeout(LIMIT * 3, arrived).await.unwrap();
    log.close().await;
    let events: Vec<_> = records
        .iter()
        .map(|record| PlaybackEvent::from_bytes(&record.event).unwrap())
        .collect();
    let sent = PlaybackEvent::SegmentSent {
        video: streaming.video,
        session,
        segment: 1,
        quality: streaming.quality,
        node,
    };
    assert_eq!(events, [sent]);
}

/// Check 7 of milestone 5, with a player that is made by hand.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker and FFmpeg, and takes about two minutes"]
async fn one_viewer_makes_a_video_hot_and_counts_as_one_even_after_a_kill() {
    let analytics = free_address().await.to_string();
    let streaming = Streaming::start(&["--analytics", &analytics]).await;
    let (env, video) = (&streaming.env, streaming.video);
    let folder = tempfile::tempdir().unwrap();
    let start = || {
        let kafka = &streaming.broker.address;
        let mut command = count_events(&streaming.cluster, &analytics, kafka, folder.path());
        command.args(["--hot-viewers", "1", "--hot-windows", "1"]);
        command.args(["--quiet-viewers", "1", "--quiet-windows", "2"]);
        KilledOnDrop(command.stdout(Stdio::null()).spawn().unwrap())
    };
    let mut plays = [0, 0];
    let mut play = async || {
        let session = SessionId::from_bytes([7; 16]);
        let segment = plays.iter().sum::<u64>() % 2;
        streaming.watch(segment as u32, Some(session)).await;
        streaming.report(segment as u32, session).await;
        plays[segment as usize] += 1;
        env.clock.sleep(Duration::from_secs(4)).await;
        plays
    };
    let node = &streaming.nodes[0];
    let is_hot = async || {
        let status = node.admin().body("/v1/cluster").await;
        let status: ClusterStatus = serde_json::from_slice(&status).unwrap();
        status.hot_videos.contains_key(&video)
    };
    let analytics = format!("/v1/videos/{video}/analytics");
    let counted = async || {
        let counted = node.body(&analytics).await;
        let counted: VideoAnalytics = serde_json::from_slice(&counted).unwrap();
        // Each report has both.
        assert_eq!(counted.totals.views, counted.plays.iter().sum::<u64>());
        counted.plays
    };
    let has_counted = async |plays: [u64; 2]| {
        let waiting = async {
            while counted().await != plays {
                env.clock.sleep(POLL).await;
            }
        };
        let waited = env.timeout(LIMIT, waiting).await;
        assert!(waited.is_ok(), "{:?}, not {plays:?}", counted().await);
    };
    let viewers = async || {
        let viewers = node.admin().body("/v1/cluster/viewers").await;
        serde_json::from_slice::<HotVideoViewers>(&viewers).unwrap()
    };
    let one = HotVideoViewers {
        viewers: BTreeMap::from([(video, 1)]),
    };

    let counting = start();
    let turned_hot = async {
        while !is_hot().await {
            play().await;
        }
    };
    env.timeout(LIMIT * 3, turned_hot).await.unwrap();
    // A gateway hears of it a second later.
    for _ in 0..5 {
        play().await;
        assert_eq!(viewers().await, one);
    }
    let played = play().await;
    has_counted(played).await;

    drop(counting);
    let _counting = start();
    for _ in 0..5 {
        play().await;
    }
    assert_eq!(viewers().await, one);
    let played = play().await;
    has_counted(played).await;
    assert!(is_hot().await);

    let cooled = async {
        while is_hot().await {
            env.clock.sleep(POLL).await;
        }
    };
    env.timeout(LIMIT * 3, cooled).await.unwrap();
    println!("played {played:?}");
}

/// Reads all that Kafka has of a topic with one partition, by the same rule as the analytics node.
/// Also returns how many events it skipped, because they came again.
async fn read_logged<E>(env: &Env, log: &KafkaLog) -> (Vec<Logged<E>>, usize)
where
    Logged<E>: Event,
{
    const NOTHING_LEFT: Duration = Duration::from_secs(3);
    let (mut offset, mut again) = (Offset::default(), 0);
    let mut events = Vec::<Logged<E>>::new();
    let topic = Logged::<E>::TOPIC;
    let mut limit = LIMIT;
    while let Ok(records) = env
        .timeout(limit, log.read(topic, Partition::new(0), offset))
        .await
    {
        limit = NOTHING_LEFT;
        for record in records.unwrap() {
            offset = record.offset.next();
            let event = Logged::<E>::from_bytes(&record.event).unwrap();
            if events.last().is_none_or(|last| event.number > last.number) {
                events.push(event);
            } else {
                again += 1;
            }
        }
    }
    println!("{topic}: {} events, and {again} came again", events.len());
    (events, again)
}

/// Two leaders die, one while Kafka does not answer and one while it is away.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker, and takes about a minute"]
async fn every_change_reaches_kafka_and_the_timeline_whoever_dies() {
    let env = Env::real();
    let broker = Broker::create(&env).await;
    broker.start();
    let cluster = Cluster::new().await;
    let analytics = free_address().await.to_string();
    let start = |node| {
        let events = ["--kafka", &broker.address, "--analytics", &analytics];
        let silence = ["--suspect-after", "2", "--down-after", "8"];
        cluster.start_with(node, &[events, silence].concat())
    };
    let mut nodes: Vec<_> = (0..NODES).map(start).collect();
    let folder = tempfile::tempdir().unwrap();
    let mut counting = count_events(&cluster, &analytics, &broker.address, folder.path());
    let _counting = KilledOnDrop(counting.stdout(Stdio::null()).spawn().unwrap());

    let (path, _) = create_file(folder.path(), 1);
    let put = async |node: &Node| {
        let gateway = format!("http://127.0.0.1:{}", node.port);
        let uploaded = video_cli::put(env.clone(), gateway.parse().unwrap(), &path, |_| {}).await;
        uploaded.unwrap().video.id
    };
    let delete = async |node: &Node, video: VideoId| {
        let path = format!("/v1/videos/{video}");
        let (deleted, _) = node.admin().send(Method::DELETE, &path, "").await;
        assert!(deleted.is_success(), "{deleted}");
    };
    let leader = async |node: &Node| {
        let leader = node.wait_for_cluster().await.leader.unwrap();
        leader.get() as usize - 1
    };
    let outbox = async |node: &Node| node.wait_for_cluster().await.outbox;
    let until_all_is_out = async |node: &Node| {
        let waiting = async {
            while outbox(node).await.is_none_or(|outbox| outbox.waiting > 0) {
                env.clock.sleep(POLL).await;
            }
        };
        let waited = env.timeout(LIMIT * 3, waiting).await;
        assert!(waited.is_ok(), "{:?}", outbox(node).await);
    };
    let next = |node: usize| (node + 1) % NODES;
    let id = |node: usize| NodeId::new(node as u64 + 1);

    until_all_is_out(&nodes[0]).await;
    let first = put(&nodes[0]).await;
    let away = next(leader(&nodes[0]).await);
    nodes[away].kill();
    let other = &nodes[next(away)];
    other.wait_for(away, Health::Down).await;
    until_all_is_out(other).await;

    // Kafka stores what this leader has sent only once it is dead, and the next one sends it again.
    broker.freeze();
    nodes[away] = start(away);
    nodes[away].wait_for(away, Health::Responding).await;
    let sender = leader(&nodes[away]).await;
    env.clock.sleep(Duration::from_secs(3)).await;
    nodes[sender].kill();
    nodes[sender] = start(sender);
    broker.thaw();
    delete(&nodes[away], first).await;
    until_all_is_out(&nodes[away]).await;

    broker.kill();
    let before = env.clock.instant();
    let second = put(&nodes[0]).await;
    let saved = env.clock.instant();
    let check_oldest = async |node: &Node, waiting: u64| {
        let now = env.clock.instant();
        let least = (now - saved).saturating_sub(Duration::from_millis(10));
        let outbox = outbox(node).await.unwrap();
        let age = Duration::from_millis(outbox.oldest_millis_ago.unwrap());
        let most = env.clock.instant() - before;
        assert!((least..=most).contains(&age), "{outbox:?}");
        assert_eq!((outbox.waiting, outbox.dropped), (waiting, 0));
    };
    env.clock.sleep(Duration::from_secs(3)).await;
    check_oldest(&nodes[0], 1).await;

    let dead = leader(&nodes[0]).await;
    nodes[dead].kill();
    let other = &nodes[next(dead)];
    other.wait_for(dead, Health::Down).await;
    let third = put(other).await;
    nodes[dead] = start(dead);
    nodes[dead].wait_for(dead, Health::Responding).await;
    check_oldest(&nodes[dead], 4).await;
    broker.start();
    until_all_is_out(&nodes[dead]).await;

    delete(&nodes[dead], second).await;
    until_all_is_out(&nodes[dead]).await;

    let log = Arc::new(KafkaLog::new(env.clone(), &broker.address).unwrap());
    let (videos, _) = read_logged::<VideoEvent>(&env, &log).await;
    let (changes, again) = read_logged::<ClusterEvent>(&env, &log).await;
    assert!(again > 0, "the first return should have arrived twice");
    log.close().await;
    let of_one_cluster = videos.iter().map(|event| event.cluster);
    let mut of_one_cluster = of_one_cluster.chain(changes.iter().map(|event| event.cluster));
    assert!(of_one_cluster.all(|cluster| cluster == videos[0].cluster));

    let videos: Vec<_> = videos.into_iter().map(|event| event.change).collect();
    let VideoEvent::Saved { original, .. } = videos[0] else {
        panic!("{videos:?}");
    };
    let saved = |video| VideoEvent::Saved { video, original };
    let deleted = |video| VideoEvent::Deleted { video };
    let expected = [
        saved(first),
        deleted(first),
        saved(second),
        saved(third),
        deleted(second),
    ];
    assert_eq!(videos, expected);
    let expected = [
        ClusterEvent::NodeDown { node: id(away) },
        ClusterEvent::NodeBack { node: id(away) },
        ClusterEvent::NodeDown { node: id(dead) },
        ClusterEvent::NodeBack { node: id(dead) },
    ];
    let happened: Vec<_> = changes.iter().map(|event| event.change).collect();
    assert_eq!(happened, expected);

    let timeline = nodes[0].admin().body("/v1/cluster/events").await;
    let timeline: Timeline = serde_json::from_slice(&timeline).unwrap();
    let changes = changes.into_iter().map(|event| TimelineEvent {
        at: event.at,
        change: event.change,
    });
    assert_eq!(timeline.events, changes.collect::<Vec<_>>());
}

/// Leads to the nodes that run now, because each start gets a new port.
#[derive(Clone)]
struct ToNodes {
    network: Arc<dyn Network>,
    /// The hosts `0`, `1` and `2` stand for these.
    ports: Arc<[AtomicU16; NODES]>,
    /// The last node that somebody wanted to connect to.
    wanted: watch::Sender<usize>,
    /// While somebody holds this, connections have to wait.
    gate: Arc<Mutex<()>>,
}

impl ToNodes {
    fn new(nodes: &[Node]) -> Self {
        let ports = [0, 1, 2].map(|node: usize| AtomicU16::new(nodes[node].port));
        Self {
            network: Env::real().network,
            ports: Arc::new(ports),
            wanted: watch::Sender::default(),
            gate: Arc::default(),
        }
    }

    fn move_to(&self, node: usize, port: u16) {
        self.ports[node].store(port, Ordering::Relaxed);
    }
}

impl Network for ToNodes {
    fn listen(&self, address: SocketAddr) -> BoxFuture<'_, io::Result<Box<dyn Listener>>> {
        self.network.listen(address)
    }

    fn connect<'a>(&'a self, host: &'a str, _: u16) -> BoxFuture<'a, io::Result<Connection>> {
        Box::pin(async move {
            let node: usize = host.parse().unwrap();
            self.wanted.send_replace(node);
            drop(self.gate.lock().await);
            let port = self.ports[node].load(Ordering::Relaxed);
            self.network.connect("127.0.0.1", port).await
        })
    }
}

/// How [`ToNodes`] knows the three nodes.
const GATEWAYS: &str = "http://0,http://1,http://2";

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

fn create_file(folder: &Path, mebibytes: usize) -> (PathBuf, Box<dyn File>) {
    let path = folder.join("talk.mp4");
    let file = Env::real().disk.create_new(&path).unwrap();
    for number in 0..mebibytes {
        let offset = (number * MIB) as u64;
        file.write_at(offset, &block(number)).unwrap();
    }
    // Only a video gets a job.
    file.write_at(0, b"\0\0\0\x18ftypisom").unwrap();
    (path, file)
}

async fn put_through_kills(mebibytes: usize) {
    let folder = tempfile::tempdir().unwrap();
    let (path, file) = create_file(folder.path(), mebibytes);
    let cluster = Cluster::new().await;
    let mut nodes = cluster.start_all().await;
    let network = ToNodes::new(&nodes);
    let (report, mut seen) = watch::channel(Seen::default());
    let mut env = Env::real();
    env.network = Arc::new(network.clone());
    let uploading = tokio::spawn(async move {
        let gateways = GATEWAYS.parse().unwrap();
        let note = move |progress: Progress<'_>| {
            report.send_modify(|seen| match progress {
                Progress::Read { .. } => {}
                Progress::Sent { parts, .. } => seen.parts_sent = parts,
                Progress::Waiting(_) => seen.failures += 1,
            });
        };
        video_cli::put(env, gateways, &path, note).await
    });

    let parts = mebibytes * MIB / MAX_CHUNK_SIZE as usize;
    for kill in 1..=4 {
        let sent = |seen: &Seen| seen.parts_sent >= parts * kill / 6;
        seen.wait_for(sent).await.unwrap();
        let mut wanted = network.wanted.subscribe();
        // Otherwise the upload could be over before its gateway dies, or before that is back.
        let closed = network.gate.lock().await;
        wanted.changed().await.unwrap();
        let node = *wanted.borrow();
        let failures = seen.borrow().failures;
        nodes[node].kill();
        drop(closed);
        seen.wait_for(|seen| seen.failures > failures)
            .await
            .unwrap();
        let closed = network.gate.lock().await;
        nodes[node] = cluster.start(node);
        network.move_to(node, nodes[node].port);
        drop(closed);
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

/// Plays or saves a video again and again at video speed. If it breaks off, the next node has to
/// send the rest.
struct Viewer {
    /// Each time the video begins, the viewer asks this node first.
    node: usize,
    network: ToNodes,
    path: String,
    /// The version that every node has to send, if the video is saved and not played.
    version: Option<HeaderValue>,
    file: Box<dyn File>,
    is_over: Arc<AtomicBool>,
}

impl Viewer {
    /// Returns the longest time without data.
    async fn watch(self) -> Duration {
        let env = Env::real();
        let size = self.file.size().unwrap();
        let (mut node, mut offset, mut expected) = (self.node, 0, Vec::new());
        let (mut longest, mut waiting_since) = (Duration::ZERO, env.clock.instant());
        let is_over = || self.is_over.load(Ordering::Relaxed);
        while !is_over() {
            let mut answer = self.ask(&env, node, offset).await;
            while let Some(body) = &mut answer
                && !is_over()
                && let Ok(Some(Ok(frame))) = env.timeout(LONGEST_SILENCE, body.frame()).await
            {
                longest = longest.max(env.clock.instant() - waiting_since);
                let data = frame.into_data().unwrap();
                expected.resize(data.len(), 0);
                self.file.read_at(offset, &mut expected).unwrap();
                assert!(data == expected, "wrong bytes from node {node}");
                offset += data.len() as u64;
                let time = Duration::from_secs(1) * data.len() as u32 / BYTES_PER_SECOND;
                env.clock.sleep(time).await;
                waiting_since = env.clock.instant();
            }
            if offset == size {
                (node, offset) = (self.node, 0);
            } else {
                node = (node + 1) % NODES;
                env.clock.sleep(POLL).await;
            }
        }
        longest.max(env.clock.instant() - waiting_since)
    }

    async fn ask(&self, env: &Env, node: usize, from: u64) -> Option<Incoming> {
        let host = node.to_string();
        let connecting = self.network.connect(&host, 0);
        let stream = env.timeout(LONGEST_SILENCE, connecting).await.ok()?.ok()?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await.ok()?;
        tokio::spawn(connection);
        let mut request = Request::get(&self.path)
            .header("host", "node")
            .header("range", format!("bytes={from}-"))
            .body(Full::<Bytes>::default())
            .unwrap();
        let version = self.version.clone();
        request
            .headers_mut()
            .extend(version.map(|version| (IF_RANGE, version)));
        let answering = sender.send_request(request);
        let answer = env.timeout(LONGEST_SILENCE, answering).await.ok()?.ok()?;
        match answer.status() {
            StatusCode::PARTIAL_CONTENT => Some(answer.into_body()),
            StatusCode::SERVICE_UNAVAILABLE => None,
            status => panic!("{status} from node {node}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_video_plays_on_while_each_node_is_killed_in_turn() {
    let folder = tempfile::tempdir().unwrap();
    let (path, _) = create_file(folder.path(), 64);
    let cluster = Cluster::new().await;
    let mut nodes = cluster.start_all().await;
    let network = ToNodes::new(&nodes);
    let mut env = Env::real();
    env.network = Arc::new(network.clone());
    let gateways = GATEWAYS.parse().unwrap();
    let video = video_cli::put(env.clone(), gateways, &path, |_| {}).await;
    let video = video.unwrap().video;

    let original = format!("/v1/videos/{}/original", video.id);
    let download = format!("/v1/videos/{}/download", video.id);
    let (answer, _) = nodes[0].exchange(Method::HEAD, &download, "").await;
    let version = Some(answer.headers()[ETAG].clone());

    let is_over = Arc::new(AtomicBool::new(false));
    let start = |node, path_of_video: &str, version| {
        let viewer = Viewer {
            node,
            network: network.clone(),
            path: path_of_video.to_owned(),
            version,
            file: env.disk.open(&path).unwrap(),
            is_over: Arc::clone(&is_over),
        };
        tokio::spawn(viewer.watch())
    };
    let viewers: Vec<_> = (0..NODES)
        .flat_map(|node| {
            [
                start(node, &original, None),
                start(node, &download, version.clone()),
            ]
        })
        .collect();

    let mut elections = Vec::new();
    // It starts with the leader, so that at least one of the kills causes an election.
    let first = nodes[0].wait_for_cluster().await.leader.unwrap();
    for kill in 0..NODES {
        let victim = (first.get() as usize - 1 + kill) % NODES;
        let survivor = (victim + 1) % NODES;
        let leader = nodes[survivor].wait_for_cluster().await.leader;
        let start = env.clock.instant();
        nodes[victim].kill();
        // Only a leader that is alive can answer.
        let next = nodes[survivor].wait_for_cluster().await.leader;
        if leader == Some(NodeId::new(victim as u64 + 1)) {
            assert_ne!(next, leader);
            elections.push(env.clock.instant() - start);
        }
        env.clock.sleep(TIME_AWAY).await;
        nodes[victim] = cluster.start(victim);
        network.move_to(victim, nodes[victim].port);
        nodes[victim].wait_for_cluster().await;
    }
    is_over.store(true, Ordering::Relaxed);
    let mut longest_gap = Duration::ZERO;
    for viewer in viewers {
        longest_gap = longest_gap.max(viewer.await.unwrap());
    }
    println!("the longest gap was {longest_gap:?}, and a new leader took {elections:?}");
    assert!(longest_gap < PLAYER_BUFFER, "{longest_gap:?}");
    let longest_election = elections.iter().max().unwrap();
    assert!(*longest_election < TIME_TO_ELECT, "{elections:?}");
}
