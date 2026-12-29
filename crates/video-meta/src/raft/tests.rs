//! Several nodes in one process, over the real network. Each has its own runtime, and dropping
//! that is like killing the process: its tasks end and its connections close.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    future::pending,
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroU32,
    process,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU16, Ordering},
    },
    thread,
    time::Duration,
};

use bytes::Bytes;
use futures_util::{Stream, stream};
use openraft::{
    RaftNetworkFactory, RaftNetworkV2, async_runtime::WatchReceiver, network::RPCOption,
    raft::VoteRequest,
};
use tempfile::TempDir;
use tokio::runtime::{Builder, Runtime};
use video_env::{Connection, Env, Listener};
use video_rpc::{
    CheckIns, Json, KnownMap, MetadataServices, RemoteMetadata, RemoteRaft, RpcError, Services,
};
use video_types::{
    AudioFormat, Change, CheckIn, CheckInAnswer, ChunkId, ClusterMap, Command, CommandSet,
    Counters, Encoded, Epoch, EventLog, FailureDomain, FileKind, FrameRate, GarbageLimits, Heat,
    Homes, HotList, InstanceId, Job, JobOutput, Jobs, LiveLists, MAX_CHUNKS, MapChange, Metadata,
    Node as MapNode, NodeChunks, NodeId, Object, Offset, Outcome, OwnerHash, Partition, Plan,
    Progress, Quality, Record, Rendition, Reply, RequestId, Segment, StoreError, Target, Task,
    TimeWindow, Timestamp, Timing, ToolVersion, Topic, Upload, UploadId, VideoFormat, VideoId,
    WorkerId,
};

use super::{
    GroupMetadata, Member, Profile, RaftMetadata, RaftMetadataError, RaftSettings, SilenceLimits,
    TypeConfig, Vote, network::Network,
};
use crate::State;

const PATIENCE: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(5);
const RARELY: u64 = 5_000;
const NODES: [u64; 3] = [1, 2, 3];

type Addresses = BTreeMap<NodeId, String>;

const MP4: FileKind = FileKind::Video(VideoFormat::Mp4);

fn commit(request: u8, upload: &Upload, chunks: usize, owner: Option<OwnerHash>) -> Change {
    let chunks = vec![ChunkId::of(b"chunk"); chunks];
    Change::CommitVideo {
        upload_id: upload.id,
        title: format!("Talk {request}"),
        name: "talk.mp4".into(),
        media_type: "video/mp4".into(),
        kind: MP4,
        object: Object::new(chunks.len() as u64, 1, chunks).unwrap(),
        owner,
    }
}

fn request_id(number: u8) -> RequestId {
    RequestId::from_bytes([number; 16])
}

/// Keeps the topic of each event that was published.
#[derive(Default)]
struct Topics(Mutex<Vec<Topic>>);

impl EventLog for Topics {
    fn offer(&self, _: Topic, _: Target, _: Bytes) {}

    fn publish(&self, topic: Topic, _: Target, _: Bytes) -> Reply<'_, ()> {
        self.0.lock().unwrap().push(topic);
        Box::pin(async { Ok(()) })
    }

    fn partitions(&self, _: Topic) -> Reply<'_, Vec<Partition>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn read(&self, _: Topic, _: Partition, _: Offset) -> Reply<'_, Vec<Record>> {
        Box::pin(pending())
    }
}

struct NoChunks;

impl NodeChunks for NoChunks {
    fn put(&self, id: ChunkId, _: Bytes) -> Reply<'_, ()> {
        Box::pin(async move { Err(StoreError::NotFound(id)) })
    }

    fn get(&self, id: ChunkId) -> Reply<'_, Bytes> {
        Box::pin(async move { Err(StoreError::NotFound(id)) })
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        Box::pin(async move { Ok(vec![None; ids.len()]) })
    }

    fn have(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<bool>> {
        Box::pin(async move { Ok(vec![false; ids.len()]) })
    }
}

fn accept(listener: Box<dyn Listener>) -> impl Stream<Item = Connection> {
    stream::unfold(listener, |listener| async move {
        let (connection, _) = listener.accept().await.unwrap();
        Some((connection, listener))
    })
}

/// Below the range that systems use for outgoing connections, or one of those could take the
/// port of a node that is down. Each process has 100 ports, so two test runs do not collide.
async fn free_address(env: &Env) -> String {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let first = (process::id() % 120) as u16 * 100;
    loop {
        let port = 20_000 + (first + NEXT.fetch_add(1, Ordering::Relaxed)) % 12_000;
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        if env.network.listen(address).await.is_ok() {
            return address.to_string();
        }
    }
}

fn profile(number: u64, address: SocketAddr) -> Profile {
    Profile {
        address: address.to_string(),
        capacity: 1_000,
        failure_domain: FailureDomain::new(format!("domain-{number}")),
    }
}

struct Node {
    metadata: Arc<RaftMetadata>,
    /// What its clients see.
    group: Arc<GroupMetadata>,
    runtime: Runtime,
}

impl Node {
    fn start(
        number: u64,
        folder: &TempDir,
        listen: &str,
        nodes: Addresses,
        every: u64,
        silence: SilenceLimits,
    ) -> Self {
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let settings = RaftSettings {
            node_id: NodeId::new(number),
            nodes,
            snapshot_every: every,
            silence,
            garbage: GarbageLimits::default(),
        };
        let listen: SocketAddr = listen.parse().unwrap();
        let folder = folder.path().to_owned();
        let (metadata, group) = runtime.block_on(async {
            let env = Env::real();
            let listener = env.network.listen(listen).await.unwrap();
            let map = Arc::new(KnownMap::new(env.clone()));
            let metadata = RaftMetadata::open(env, folder, settings).await.unwrap();
            let metadata = Arc::new(metadata);
            let services = Services {
                chunks: Arc::new(NoChunks),
                metadata: Some(MetadataServices::of(&metadata)),
                map: Arc::clone(&map),
            };
            tokio::spawn(video_rpc::serve(accept(listener), services, pending()));
            let creator = Arc::clone(&metadata);
            tokio::spawn(async move { creator.create_group().await.unwrap() });
            let leader = Arc::clone(&metadata);
            tokio::spawn(async move { leader.keep_renewing_jobs().await });
            let leader = Arc::clone(&metadata);
            tokio::spawn(async move { leader.end_lost_leases().await });
            let group = Arc::new(GroupMetadata::new(Arc::clone(&metadata)).unwrap());
            let (member, profile) = (Arc::clone(&group), profile(number, listen));
            tokio::spawn(async move {
                member
                    .keep_checking_in(profile, &map, Counters::default)
                    .await
            });
            (metadata, group)
        });
        Self {
            metadata,
            group,
            runtime,
        }
    }

    fn propose(&self, request: u8, change: Change) -> Result<Outcome, RaftMetadataError> {
        let proposed = self.metadata.propose(request_id(request), change);
        self.runtime.block_on(proposed)
    }

    /// What keeps this node from creating a group.
    fn obstacle(&self) -> String {
        let members = self.runtime.block_on(async {
            let nodes = self.metadata.candidates().unwrap();
            self.metadata.find_members(&nodes).await
        });
        members.unwrap_err().to_string()
    }

    fn in_group(&self) -> bool {
        self.runtime
            .block_on(self.metadata.raft.is_initialized())
            .unwrap()
    }

    fn leads(&self) -> bool {
        self.metadata.raft.is_leader()
    }

    fn state(&self) -> State {
        self.metadata.state.read(State::clone)
    }

    fn map(&self) -> ClusterMap {
        self.metadata
            .state
            .read(|state| state.cluster_map().clone())
    }

    fn members(&self) -> BTreeSet<InstanceId> {
        self.metadata.raft.voter_ids().collect()
    }

    fn term(&self) -> u64 {
        self.metadata.raft.metrics().borrow_watched().current_term
    }

    fn last_log(&self) -> Option<u64> {
        self.metadata.raft.metrics().borrow_watched().last_log_index
    }

    fn purged(&self) -> Option<u64> {
        let metrics = self.metadata.raft.metrics();
        metrics.borrow_watched().purged.map(|last| last.index())
    }
}

struct Cluster {
    env: Env,
    runtime: Runtime,
    addresses: Addresses,
    folders: BTreeMap<u64, TempDir>,
    running: BTreeMap<u64, Node>,
    snapshot_every: u64,
    silence: SilenceLimits,
}

impl Cluster {
    fn new(snapshot_every: u64) -> Self {
        let env = Env::real();
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let address = |number| {
            let address = runtime.block_on(free_address(&env));
            (NodeId::new(number), address)
        };
        Self {
            addresses: NODES.map(address).into(),
            folders: NODES
                .map(|number| (number, tempfile::tempdir().unwrap()))
                .into(),
            running: BTreeMap::new(),
            snapshot_every,
            silence: SilenceLimits::default(),
            env,
            runtime,
        }
    }

    fn free_address(&self) -> String {
        self.runtime.block_on(free_address(&self.env))
    }

    fn pause(&self, time: Duration) {
        self.runtime
            .block_on(async { self.env.clock.sleep(time).await });
    }

    /// Starts all three nodes and waits until one leads.
    fn started(snapshot_every: u64) -> Self {
        let mut cluster = Self::new(snapshot_every);
        cluster.start(NODES);
        cluster.leader();
        cluster
    }

    fn address(&self, number: u64) -> &str {
        &self.addresses[&NodeId::new(number)]
    }

    fn start(&mut self, numbers: impl IntoIterator<Item = u64>) {
        for number in numbers {
            let folder = &self.folders[&number];
            let addresses = self.addresses.clone();
            let listen = self.address(number);
            let every = self.snapshot_every;
            let node = Node::start(number, folder, listen, addresses, every, self.silence);
            assert!(self.running.insert(number, node).is_none());
        }
    }

    fn kill(&mut self, number: u64) {
        let Node {
            metadata,
            group,
            runtime,
        } = self.running.remove(&number).unwrap();
        drop((metadata, group));
        runtime.shutdown_timeout(PATIENCE);
    }

    fn empty_disk(&self, number: u64) {
        let files = self.env.disk.read_dir(self.folders[&number].path());
        for file in files.unwrap() {
            self.env.disk.remove_file(&file.path).unwrap();
        }
    }

    fn wait<T>(&self, goal: &str, mut done: impl FnMut(&Self) -> Option<T>) -> T {
        for _ in 0..PATIENCE.as_millis() / POLL.as_millis() {
            if let Some(result) = done(self) {
                return result;
            }
            self.pause(POLL);
        }
        panic!("waited too long until {goal}")
    }

    fn leader(&self) -> u64 {
        self.wait("a node leads", |cluster| {
            let mut nodes = cluster.running.iter();
            nodes.find_map(|(number, node)| node.leads().then_some(*number))
        })
    }

    fn follower(&self) -> u64 {
        let leader = self.leader();
        *self
            .running
            .keys()
            .find(|number| **number != leader)
            .unwrap()
    }

    /// Asks one node after another until one accepts, always with the same request ID.
    fn propose(&self, request: u8, change: &Change) -> Outcome {
        self.wait("a change is accepted", |cluster| {
            let mut nodes = cluster.running.values();
            nodes.find_map(|node| node.propose(request, change.clone()).ok())
        })
    }

    /// Asks one node, and repeats the request until there is an answer, as a client does.
    fn ask<T>(&self, number: u64, ask: impl Fn(&GroupMetadata) -> Reply<'_, T>) -> T {
        let node = &self.running[&number];
        self.wait("the node answers", |_| {
            match node.runtime.block_on(ask(&node.group)) {
                Err(StoreError::Unavailable(_)) => None,
                answer => Some(answer.unwrap()),
            }
        })
    }

    fn open_upload(&self, request: u8) -> Upload {
        match self.propose(request, &Change::OpenUpload) {
            Outcome::UploadOpened(upload) => upload,
            other => panic!("{other:?}"),
        }
    }

    fn commit_video(&self, request: u8, upload: &Upload, chunks: usize) -> VideoId {
        match self.propose(request, &commit(request, upload, chunks, None)) {
            Outcome::VideoCommitted(id) => id,
            other => panic!("{other:?}"),
        }
    }

    /// Waits until the leader may use every command that this version knows.
    fn all_know_files(&self) {
        self.wait("every node is on the map", |cluster| {
            let leader = &cluster.running[&cluster.leader()];
            leader.metadata.all_know(CommandSet::NEWEST).then_some(())
        });
    }

    /// Kills a follower, as if a version had run there that does not know the newest commands.
    fn kill_older_follower(&mut self, request: u8) -> u64 {
        let old = self.follower();
        let node_id = NodeId::new(old);
        self.kill(old);
        let map = self.running[&self.leader()].map();
        let node = MapNode {
            commands: CommandSet::new(CommandSet::NEWEST.get() - 1),
            ..map.nodes[&node_id].clone()
        };
        let set_node = Command::UpdateClusterMap {
            epoch: map.epoch,
            change: MapChange::SetNode { node_id, node },
        };
        let updated = Outcome::ClusterMapUpdated(map.epoch.next());
        assert_eq!(self.write(request, &set_node), updated);
        old
    }

    #[track_caller]
    fn assert_waits_for_old_node(&self, request: u8, change: &Change) {
        let refused = self.running[&self.leader()].propose(request, change.clone());
        // On a busy machine, another node may lead by now.
        assert!(
            matches!(
                refused,
                Err(RaftMetadataError::OldNode | RaftMetadataError::NotLeader { .. })
            ),
            "{refused:?}"
        );
    }

    /// Has the leader write an entry that no client can ask for.
    fn write(&self, request: u8, command: &Command) -> Outcome {
        self.wait("the leader writes an entry", |cluster| {
            let leader = &cluster.running[&cluster.leader()];
            let written = leader
                .metadata
                .write(request_id(request), |_| command.clone());
            leader.runtime.block_on(written).ok()
        })
    }

    /// Plans the only video and makes its sound, which takes four requests. Returns the new chunks.
    fn make_sound(&self, request: u8) -> [ChunkId; 2] {
        let run = |request: u8, job: &Job, output, next_jobs| {
            let granted = self.write(
                request,
                &Command::GrantLease {
                    job_id: job.id,
                    worker: WorkerId::from_bytes([1; 16]),
                    deadline: Timestamp::from_millis(u64::MAX),
                },
            );
            let Outcome::LeaseGranted(token) = granted else {
                panic!("{granted:?}");
            };
            let complete = Command::CompleteJob {
                job_id: job.id,
                token,
                output,
                next_jobs,
            };
            assert_eq!(self.write(request + 1, &complete), Outcome::JobCompleted);
        };
        let number = |number| NonZeroU32::new(number).unwrap();
        let plan = Plan {
            timing: Timing {
                origin_micros: 0,
                frame_rate: FrameRate::Fps30,
                frames_per_keyframe: number(60),
                keyframes_per_segment: number(3),
            },
            frames: number(1),
            segments_per_part: number(5),
            renditions: BTreeMap::from([(
                Quality::new(360),
                Rendition {
                    width: 640,
                    height: 360,
                    max_bitrate: 700_000,
                },
            )]),
            sound_bitrate: Some(128_000),
        };
        let state = self.settle();
        let first = state.jobs().next().unwrap().job.clone();
        let jobs = plan.jobs(first.original, &first.tool);
        let sound = jobs[0].clone();
        run(request, &first, JobOutput::Planned(plan), jobs);
        let [init, segment] = [&b"init"[..], b"segment"].map(ChunkId::of);
        let encoded = Encoded {
            init,
            codec: "mp4a.40.2".into(),
            segments: vec![Segment {
                chunk: segment,
                size: 7,
                duration_micros: 1,
            }],
        };
        run(request + 2, &sound, JobOutput::Encoded(encoded), Vec::new());
        [init, segment]
    }

    /// Waits until every running node has the state of the leader.
    fn settle(&self) -> State {
        self.wait("all nodes agree", |cluster| {
            let mut states = cluster.running.values().map(Node::state);
            let first = states.next()?;
            states.all(|state| state == first).then_some(first)
        })
    }
}

#[test]
fn a_group_goes_on_without_its_leader() {
    let mut cluster = Cluster::started(RARELY);
    let first = cluster.open_upload(1);
    let leader = cluster.leader();
    cluster.kill(leader);

    let second = cluster.open_upload(2);
    assert_ne!(first.id, second.id);
    assert_eq!(cluster.open_upload(1), first);

    cluster.start([leader]);
    let state = cluster.settle();
    let now = state.now();
    assert_eq!(state.upload(first.id, now), Some(first));
    assert_eq!(state.upload(second.id, now), Some(second));
}

#[test]
fn a_group_needs_an_answer_from_every_node() {
    let mut cluster = Cluster::new(RARELY);
    cluster.start([1, 2]);
    cluster.pause(Duration::from_secs(3));
    assert!(!cluster.running.values().any(Node::in_group));

    cluster.start([3]);
    cluster.open_upload(1);
    cluster.settle();
    let instances = cluster
        .running
        .values()
        .map(|node| node.metadata.instance_id);
    assert_eq!(cluster.running[&2].members(), instances.collect());
}

/// The founder is the risky one, because it could create a second group.
#[test]
fn a_node_that_lost_its_disk_is_refused_and_the_others_go_on() {
    thread::scope(|scope| {
        for lost in [1, 3] {
            scope.spawn(move || lose_the_disk(lost));
        }
    });
}

fn lose_the_disk(lost: u64) {
    let mut cluster = Cluster::started(RARELY);
    let before = cluster.open_upload(1);
    let old = cluster.running[&lost].metadata.instance_id;
    let map = cluster.wait("every node is on the map", |cluster| {
        let map = cluster.running[&lost].map();
        (map.nodes.len() == NODES.len()).then_some(map)
    });
    cluster.kill(lost);
    cluster.empty_disk(lost);
    cluster.start([lost]);
    let after = cluster.open_upload(2);

    // Long enough for a node to ask for the group again, and to call an election.
    cluster.pause(Duration::from_secs(4));
    let stranger = cluster.running.remove(&lost).unwrap();
    assert_ne!(stranger.metadata.instance_id, old);
    assert!(!stranger.in_group());
    assert_eq!(stranger.state(), State::default());
    let refused = stranger.propose(3, Change::OpenUpload);
    let unknown = RaftMetadataError::NotLeader { leader: None };
    assert_eq!(
        format!("{refused:?}"),
        format!("{:?}", Err::<(), _>(unknown))
    );

    let check_in = CheckIn {
        node_id: NodeId::new(lost),
        node: MapNode {
            instance_id: stranger.metadata.instance_id,
            ..map.nodes[&NodeId::new(lost)].clone()
        },
        epoch: Epoch::default(),
        time: Timestamp::default(),
        counters: Counters::default(),
    };
    let answer = stranger.runtime.block_on(stranger.group.check_in(check_in));
    assert_eq!(answer.unwrap(), CheckInAnswer::NumberTaken(old));

    let sent = stranger.runtime.block_on(async {
        let raft = RemoteRaft::new(Env::real(), cluster.address(lost)).unwrap();
        let message = Json::of(&()).unwrap();
        raft.append(old, message, PATIENCE).await
    });
    assert!(matches!(sent, Err(RpcError::Failed(_))), "{sent:?}");

    let state = cluster.settle();
    assert_eq!(*state.cluster_map(), map);
    for upload in [before, after] {
        assert_eq!(state.upload(upload.id, state.now()), Some(upload));
    }
}

/// Whatever it managed to send, the group has the same three members in the end.
#[test]
fn a_founder_that_dies_while_it_creates_the_group_finishes_later() {
    thread::scope(|scope| {
        for delay in [0, 1, 5, 20, 100] {
            scope.spawn(move || {
                let mut cluster = Cluster::new(RARELY);
                cluster.start(NODES);
                cluster.wait("the group exists", |cluster| {
                    cluster.running[&1].in_group().then_some(())
                });
                cluster.pause(Duration::from_millis(delay));
                cluster.kill(1);
                cluster.start([1]);

                cluster.open_upload(1);
                cluster.settle();
                let nodes = cluster.running.values();
                let instances: BTreeSet<_> = nodes.map(|node| node.metadata.instance_id).collect();
                assert_eq!(instances.len(), NODES.len());
                for node in cluster.running.values() {
                    assert_eq!(node.members(), instances);
                }
            });
        }
    });
}

#[test]
fn no_group_is_created_with_a_copied_disk() {
    let mut cluster = Cluster::new(RARELY);
    cluster.start([2]);
    cluster.kill(2);
    let file = |number| cluster.folders[&number].path().join("raft.redb");
    fs::copy(file(2), file(3)).unwrap();
    cluster.start(NODES);
    let reason = "node 3 runs on a copy of another node's disk";
    assert_eq!(cluster.running[&1].obstacle(), reason);
}

#[test]
fn no_group_is_created_with_an_address_that_leads_elsewhere() {
    let mut cluster = Cluster::new(RARELY);
    let right = cluster.address(3).to_owned();
    let second = cluster.address(2).to_owned();
    cluster.addresses.insert(NodeId::new(3), second);
    cluster.start([1, 2]);
    let reason = "the address of node 3 leads to another node";
    assert_eq!(cluster.running[&1].obstacle(), reason);
    cluster.kill(1);

    // Another node 1, while the list leads to the first.
    cluster.addresses.insert(NodeId::new(3), right);
    cluster.start([1, 3]);
    let (folder, nodes) = (tempfile::tempdir().unwrap(), cluster.addresses.clone());
    let elsewhere = cluster.free_address();
    let silence = SilenceLimits::default();
    let twin = Node::start(1, &folder, &elsewhere, nodes, RARELY, silence);
    let reason = "the address of node 1 leads to another node";
    assert_eq!(twin.obstacle(), reason);
}

#[test]
fn a_node_that_was_away_gets_the_entries_in_messages_of_any_size() {
    let mut cluster = Cluster::started(RARELY);
    cluster.all_know_files();
    let away = cluster.follower();
    cluster.kill(away);
    for request in 0..10 {
        let upload = cluster.open_upload(request);
        cluster.commit_video(100 + request, &upload, MAX_CHUNKS);
    }
    cluster.start([away]);
    assert_eq!(cluster.settle().videos().len(), 10);
}

#[test]
fn a_node_that_was_away_for_long_gets_a_snapshot() {
    let mut cluster = Cluster::started(20);
    cluster.all_know_files();
    let away = cluster.follower();
    let last_log = cluster.running[&away].last_log();
    cluster.kill(away);
    for request in 0..50 {
        let upload = cluster.open_upload(request);
        cluster.commit_video(100 + request, &upload, 1_000);
    }
    let leader = cluster.leader();
    cluster.wait(
        "the leader has dropped what the other node lacks",
        |cluster| (cluster.running[&leader].purged() > last_log).then_some(()),
    );
    cluster.start([away]);
    assert_eq!(cluster.settle().videos().len(), 50);
}

#[test]
fn a_leader_hands_over_when_asked() {
    let cluster = Cluster::started(RARELY);
    cluster.open_upload(1);
    let hand_over = |number| {
        let node = &cluster.running[&number];
        node.runtime.block_on(node.metadata.hand_over());
    };
    let first = cluster.leader();
    hand_over(cluster.follower());
    assert_eq!(cluster.leader(), first);
    // On a busy computer, no node may have answered just now, or the request comes too late. The
    // old leader then goes on. The simulations check that asking once is enough otherwise.
    let start = cluster.env.clock.instant();
    cluster.wait("another node leads", |cluster| {
        hand_over(first);
        let waited = cluster.env.clock.instant() - start;
        assert!(waited < PATIENCE, "node {first} still leads");
        (cluster.leader() != first).then_some(())
    });
    cluster.open_upload(2);
}

#[test]
fn the_metadata_nodes_must_include_the_one_that_creates_the_group() {
    let folder = tempfile::tempdir().unwrap();
    let settings = RaftSettings {
        node_id: NodeId::new(2),
        nodes: [2, 3]
            .map(|n| (NodeId::new(n), format!("node-{n}:9000")))
            .into(),
        snapshot_every: RARELY,
        silence: SilenceLimits::default(),
        garbage: GarbageLimits::default(),
    };
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    let opening = RaftMetadata::open(Env::real(), folder.path().to_owned(), settings);
    let refused = runtime.block_on(opening).err().unwrap();
    assert!(
        matches!(refused, RaftMetadataError::NoFounder),
        "{refused:?}"
    );
}

#[test]
fn a_node_without_a_majority_does_not_raise_the_term() {
    let mut cluster = Cluster::started(RARELY);
    cluster.open_upload(1);
    cluster.settle();
    let (leader, alone) = (cluster.leader(), cluster.follower());
    let term = cluster.running[&alone].term();
    for number in NODES.into_iter().filter(|number| *number != alone) {
        cluster.kill(number);
    }
    cluster.pause(Duration::from_secs(4));
    assert_eq!(cluster.running[&alone].term(), term);
    cluster.start([leader]);
    cluster.open_upload(2);
}

#[test]
fn a_node_that_is_behind_gets_no_pre_vote() {
    let cluster = Cluster::started(RARELY);
    cluster.open_upload(1);
    let leader = cluster.leader();
    let metadata = &cluster.running[&leader].metadata;
    let answer = cluster.running[&leader].runtime.block_on(async {
        let member = Member {
            node_id: metadata.node_id,
            address: cluster.address(leader).to_owned(),
        };
        let mut network = Network::new(Env::real());
        let mut peer = network.new_client(metadata.instance_id, &member).await;
        let candidate = Vote::new(1_000, InstanceId::from(9));
        let request = VoteRequest::<TypeConfig>::new(candidate, None);
        let option = RPCOption::new(PATIENCE);
        RaftNetworkV2::pre_vote(&mut peer, request, option).await
    });
    assert!(!answer.unwrap().vote_granted);
}

#[test]
fn a_leader_without_a_majority_gives_up_and_the_repeat_counts_once() {
    let mut cluster = Cluster::started(RARELY);
    // From here on, the leader knows that its clock is right.
    cluster.open_upload(2);
    let leader = cluster.leader();
    let others = NODES.into_iter().filter(|number| *number != leader);
    let others: Vec<_> = others.collect();
    for number in &others {
        cluster.kill(*number);
    }
    let unsure = cluster.running[&leader].propose(1, Change::OpenUpload);
    // On a busy machine it may have lost the lead before the others were gone.
    assert!(
        matches!(
            unsure,
            Err(RaftMetadataError::TooSlow(_) | RaftMetadataError::NotLeader { .. })
        ),
        "{unsure:?}"
    );

    cluster.start(others);
    let upload = cluster.open_upload(1);
    assert_eq!(cluster.open_upload(1), upload);
    let state = serde_json::to_value(cluster.settle()).unwrap();
    assert_eq!(state["uploads"].as_object().unwrap().len(), 2);
}

#[test]
fn only_the_leader_says_that_a_video_does_not_exist() {
    let cluster = Cluster::started(RARELY);
    let upload = cluster.open_upload(1);
    let video = cluster.commit_video(2, &upload, 1);
    cluster.settle();
    let leader = cluster.leader();
    let unknown = VideoId::from_bytes([9; 16]);
    for (number, node) in &cluster.running {
        let find = |id| node.runtime.block_on(node.metadata.video(id));
        assert_eq!(find(video).unwrap().unwrap().id, video);
        match find(unknown) {
            Ok(None) => assert_eq!(*number, leader),
            Err(RaftMetadataError::NotLeader { leader: named }) => {
                assert_eq!(named, Some(NodeId::new(leader)));
                assert_ne!(*number, leader);
            }
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn a_client_can_use_any_node() {
    let cluster = Cluster::started(RARELY);
    let unknown = [9; 16];
    for (request, [first, second, third]) in [(10, [1, 2, 3]), (20, [2, 3, 1]), (30, [3, 1, 2])] {
        let opened = cluster.ask(first, |node| {
            node.propose(request_id(request), Change::OpenUpload)
        });
        let Outcome::UploadOpened(upload) = opened else {
            panic!("{opened:?}");
        };
        let found = cluster.ask(second, |node| node.upload(upload.id));
        assert_eq!(found.as_ref(), Some(&upload));

        let commit = |node: u64| {
            cluster.ask(node, |node| {
                let change = Change::CommitVideo {
                    upload_id: upload.id,
                    title: "Talk".into(),
                    name: "talk.mp4".into(),
                    media_type: "video/mp4".into(),
                    kind: MP4,
                    object: Object::new(1, 1, vec![ChunkId::of(b"chunk")]).unwrap(),
                    owner: None,
                };
                node.propose(request_id(request + 1), change)
            })
        };
        let committed = commit(second);
        let Outcome::VideoCommitted(id) = committed else {
            panic!("{committed:?}");
        };
        assert_eq!(commit(third), committed);
        let video = cluster.ask(first, |node| node.video(id));
        assert_eq!(video.unwrap().id, id);

        let video = cluster.ask(first, |node| node.video(VideoId::from_bytes(unknown)));
        assert_eq!(video, None);
        let upload = cluster.ask(first, |node| node.upload(UploadId::from_bytes(unknown)));
        assert_eq!(upload, None);
    }
    assert_eq!(cluster.settle().videos().len(), 3);
}

#[test]
fn a_node_that_does_not_lead_refuses_what_other_nodes_ask() {
    let cluster = Cluster::started(RARELY);
    cluster.wait("a follower refuses a change", |cluster| {
        let refused = cluster.runtime.block_on(async {
            let address = cluster.address(cluster.follower());
            let follower = RemoteMetadata::new(cluster.env.clone(), address).unwrap();
            let change = Metadata::propose(&follower, request_id(1), Change::OpenUpload);
            let worker = WorkerId::from_bytes([1; 16]);
            let tool = ToolVersion::current();
            let job = Jobs::ask(&follower, request_id(2), worker, tool.clone());
            let leases = Jobs::keep_leases(&follower, worker, tool, BTreeSet::new());
            (change.await.err(), job.await.err(), leases.await.err())
        });
        let refused = <[_; 3]>::from(refused);
        let are_refused = |refused: &Option<_>| matches!(refused, Some(StoreError::Unavailable(_)));
        refused.iter().all(are_refused).then_some(())
    });
}

#[test]
fn a_node_that_is_alone_shows_what_it_has_and_refuses_the_rest() {
    let mut cluster = Cluster::started(RARELY);
    let upload = cluster.open_upload(1);
    let video = cluster.commit_video(2, &upload, 1);
    cluster.settle();
    let alone = cluster.follower();
    for number in NODES.into_iter().filter(|number| *number != alone) {
        cluster.kill(number);
    }

    let Node { group, runtime, .. } = &cluster.running[&alone];
    let found = runtime.block_on(group.video(video)).unwrap();
    assert_eq!(found.unwrap().id, video);
    assert_eq!(runtime.block_on(group.videos()).unwrap().len(), 1);

    let missing = runtime.block_on(group.video(VideoId::from_bytes([9; 16])));
    assert!(
        matches!(missing, Err(StoreError::Unavailable(_))),
        "{missing:?}"
    );
    let refused = runtime.block_on(group.propose(request_id(3), Change::OpenUpload));
    assert!(
        matches!(refused, Err(StoreError::Unavailable(_))),
        "{refused:?}"
    );
}

/// On a laptop, the leader dies before it has the change, twice between the commit and its
/// answer, and once after both.
#[test]
fn a_change_that_was_passed_on_to_a_dying_leader_counts_once() {
    thread::scope(|scope| {
        for delay in [0, 20, 60, 150].map(Duration::from_millis) {
            scope.spawn(move || lose_the_leader_after(delay));
        }
    });
}

fn lose_the_leader_after(delay: Duration) {
    let mut cluster = Cluster::started(RARELY);
    cluster.open_upload(1);
    cluster.settle();
    let leader = cluster.leader();
    let survivors: Vec<_> = NODES.into_iter().filter(|n| *n != leader).collect();

    let node = &cluster.running[&survivors[0]];
    let group = Arc::clone(&node.group);
    let first = node
        .runtime
        .spawn(async move { group.propose(request_id(2), Change::OpenUpload).await });
    cluster.pause(delay);
    cluster.kill(leader);
    let first = cluster.runtime.block_on(first).unwrap();

    let repeat = |number| {
        cluster.ask(number, |node| {
            node.propose(request_id(2), Change::OpenUpload)
        })
    };
    let outcome = repeat(survivors[1]);
    assert_eq!(repeat(survivors[0]), outcome);
    match first {
        Ok(first) => assert_eq!(first, outcome),
        Err(error) => assert!(matches!(error, StoreError::Unavailable(_)), "{error:?}"),
    }
    let state = serde_json::to_value(cluster.settle()).unwrap();
    assert_eq!(state["uploads"].as_object().unwrap().len(), 2);
}

#[test]
fn an_upload_ends_12_hours_after_it_was_opened() {
    let cluster = Cluster::started(RARELY);
    let lifetime = GarbageLimits::default().upload();
    let clock = &cluster.env.clock;
    let earliest = clock.now().saturating_add(lifetime);
    let deadline = cluster.open_upload(1).deadline;
    let latest = clock.now().saturating_add(lifetime);
    assert!((earliest..=latest).contains(&deadline));
}

/// During an update, a node that cannot read a new entry would stop. The first job is part of the
/// entry that saves the video, so nobody has to start it later.
#[test]
fn processing_is_repeated_once_every_metadata_node_knows_the_command() {
    let mut cluster = Cluster::started(RARELY);
    cluster.all_know_files();
    let upload = cluster.open_upload(2);
    let video_id = cluster.commit_video(3, &upload, 1);
    let state = cluster.settle();
    assert!(state.processing(video_id).is_some());
    assert_eq!(state.jobs().count(), 1);

    let old = cluster.kill_older_follower(1);
    let start = Change::StartProcessing { video_id };
    cluster.assert_waits_for_old_node(4, &start);
    cluster.start([old]);
    assert_eq!(cluster.propose(5, &start), Outcome::ProcessingStarted);
    assert_eq!(cluster.settle().jobs().count(), 1);
}

/// An older node would skip the name and the kind, so its state would differ from that of the
/// others.
#[test]
fn a_file_is_saved_once_every_metadata_node_knows_all_about_it() {
    let mut cluster = Cluster::started(RARELY);
    cluster.all_know_files();
    let old = cluster.kill_older_follower(1);
    let owner = OwnerHash::from_bytes([7; 32]);
    let commits = [(2, Some(owner)), (4, None)].map(|(request, owner)| {
        let upload = cluster.open_upload(request);
        (request + 1, owner, commit(request, &upload, 1, owner))
    });
    for (request, _, commit) in &commits {
        cluster.assert_waits_for_old_node(*request, commit);
    }
    assert_eq!(cluster.settle().videos().len(), 0);

    // Its client has repeated the same request all the time.
    cluster.start([old]);
    for (request, owner, commit) in &commits {
        let Outcome::VideoCommitted(id) = cluster.propose(*request, commit) else {
            panic!("the file was not saved");
        };
        let video = cluster.settle().video(id).unwrap();
        assert_eq!(video.owner, *owner);
        assert_eq!((&*video.name, video.kind), ("talk.mp4", MP4));
    }
    assert_eq!(cluster.settle().videos().len(), 2);
}

/// An older node applies the same entries without writing down any events.
#[test]
fn events_are_published_once_every_metadata_node_knows_the_command() {
    let mut cluster = Cluster::started(RARELY);
    cluster.all_know_files();
    let first = cluster.open_upload(2);
    let first = cluster.commit_video(3, &first, 1);
    let old = cluster.kill_older_follower(1);
    let log = Arc::new(Topics::default());
    for node in cluster.running.values() {
        let (metadata, log) = (Arc::clone(&node.metadata), Arc::clone(&log));
        node.runtime
            .spawn(async move { metadata.publish_events(&*log).await });
    }
    let outbox = |cluster: &Cluster| {
        let status = cluster.ask(cluster.leader(), |node| video_types::Cluster::status(node));
        status.outbox
    };

    cluster.pause(Duration::from_millis(2_500));
    assert_eq!(outbox(&cluster), None);

    cluster.start([old]);
    cluster.wait("the outbox is on", |cluster| outbox(cluster));
    cluster.propose(4, &Change::DeleteVideo { video_id: first });
    let second = cluster.open_upload(5);
    cluster.commit_video(6, &second, 1);
    cluster.wait("both events are marked", |cluster| {
        let is_out = log.0.lock().unwrap().len() >= 2;
        let outbox = outbox(cluster)?;
        (is_out && outbox.waiting == 0).then_some(())
    });
    let topics = log.0.lock().unwrap().clone();
    assert_eq!(topics, [Topic::VideoLifecycle, Topic::VideoLifecycle]);
}

/// The same goes for the command that renews jobs.
#[test]
fn jobs_are_renewed_once_every_metadata_node_knows_the_command() {
    let mut cluster = Cluster::new(RARELY);
    let lease_over = Duration::from_secs(1);
    cluster.silence = SilenceLimits::default().with_leases_over_after(lease_over);
    cluster.start(NODES);
    cluster.all_know_files();
    let upload = cluster.open_upload(2);
    cluster.commit_video(3, &upload, 1);
    let old = cluster.kill_older_follower(1);

    let first = |state: &State| state.jobs().next().unwrap().job.clone();
    let job = first(&cluster.settle());
    let older = Job::new(job.original, ToolVersion::new("older tools"), Task::Probe);
    let make_older = Command::RenewJobs {
        tool: older.tool.clone(),
        jobs: [(job.id, older.id)].into(),
    };
    assert_eq!(cluster.write(4, &make_older), Outcome::JobsRenewed);

    // A worker with the tools of the nodes stays in touch.
    let look = |cluster: &Cluster| {
        let leader = &cluster.running[&cluster.leader()];
        let worker = WorkerId::from_bytes([1; 16]);
        let word = Jobs::keep_leases(&*leader.metadata, worker, job.tool.clone(), BTreeSet::new());
        let _ = leader.runtime.block_on(word);
        cluster.pause(Duration::from_millis(100));
        first(&leader.state())
    };
    for _ in 0..40 {
        assert_eq!(look(&cluster), older);
    }
    cluster.start([old]);
    cluster.wait("the job is renewed", |cluster| {
        (look(cluster) == job).then_some(())
    });
    assert_eq!(first(&cluster.settle()), job);
}

#[test]
fn any_node_starts_the_processing_of_a_video_and_shows_how_far_it_is() {
    let cluster = Cluster::started(RARELY);
    cluster.all_know_files();
    let upload = cluster.open_upload(1);
    let video_id = cluster.commit_video(2, &upload, 1);
    let unknown = VideoId::from_bytes([9; 16]);
    for (number, request) in NODES.into_iter().zip([10, 20, 30]) {
        let shown = cluster.ask(number, |node| node.processing(video_id));
        assert_eq!(shown.unwrap().progress, Progress::Unplanned);
        assert_eq!(cluster.ask(number, |node| node.processing(unknown)), None);
        let start = |video_id, request| {
            cluster.ask(number, |node| {
                node.propose(request_id(request), Change::StartProcessing { video_id })
            })
        };
        assert_eq!(start(video_id, request), Outcome::ProcessingStarted);
        assert_eq!(start(unknown, request + 1), Outcome::NoSuchVideo);
    }
}

#[test]
fn a_file_that_is_no_video_is_neither_processed_nor_hot() {
    let cluster = Cluster::started(RARELY);
    cluster.all_know_files();
    let upload = cluster.open_upload(1);
    let mut song = commit(2, &upload, 1, None);
    if let Change::CommitVideo { kind, .. } = &mut song {
        *kind = FileKind::Audio(AudioFormat::M4a);
    }
    let Outcome::VideoCommitted(video_id) = cluster.propose(2, &song) else {
        panic!("the song was not saved");
    };
    let start = Change::StartProcessing { video_id };
    assert_eq!(cluster.propose(3, &start), Outcome::NoSuchVideo);
    let heat = Change::SetHot {
        video_id,
        heat: Heat::Hot,
        window: TimeWindow::new(1),
    };
    assert_eq!(cluster.propose(4, &heat), Outcome::NoSuchVideo);
    let state = cluster.settle();
    assert_eq!(state.all_processing(), []);
    assert_eq!(state.jobs().count(), 0);
    assert!(state.hot_list().videos.is_empty());

    // The same bytes, but this time they are a video.
    let upload = cluster.open_upload(5);
    let video = cluster.commit_video(6, &upload, 1);
    let state = cluster.settle();
    assert!(state.processing(video).is_some());
    assert_eq!(state.processing(video_id), None);
    assert_eq!(state.jobs().count(), 1);
}

/// Otherwise repair would not keep three copies of it, and the sweep would delete it a day later.
#[test]
fn the_live_list_names_the_output_of_a_job_before_it_is_published() {
    let cluster = Cluster::started(RARELY);
    cluster.all_know_files();
    let upload = cluster.open_upload(1);
    let video = cluster.commit_video(2, &upload, 1);
    let original = ChunkId::of(b"chunk");
    let list = || {
        let list = cluster.ask(cluster.leader(), |node| node.live_list(None));
        let list = list.unwrap();
        (list.version(), list.chunks().collect::<BTreeSet<_>>())
    };
    let (before, chunks) = list();
    assert_eq!(chunks, [original].into());

    let made = cluster.make_sound(10);
    let (after, chunks) = list();
    assert!(after > before);
    assert_eq!(chunks, [original].into_iter().chain(made).collect());
    let record = cluster.settle().processing(video).unwrap();
    let Progress::Planned(planned) = &record.progress else {
        panic!("{record:?}");
    };
    assert!(planned.versions.is_empty());
}

/// During an update, a node may have the list of an older leader, which names no hot videos.
#[test]
fn a_video_turns_hot_once_every_metadata_node_knows_the_command() {
    let mut cluster = Cluster::started(RARELY);
    cluster.all_know_files();
    let upload = cluster.open_upload(2);
    let video_id = cluster.commit_video(3, &upload, 1);
    let old = cluster.kill_older_follower(1);
    let made = cluster.make_sound(10);
    let set = |heat, window| Change::SetHot {
        video_id,
        heat,
        window: TimeWindow::new(window),
    };
    cluster.assert_waits_for_old_node(20, &set(Heat::Hot, 1));
    let list =
        |cluster: &Cluster, known| cluster.ask(cluster.leader(), |node| node.live_list(known));
    let news = |cluster: &Cluster| {
        cluster.wait("the leader has news", |cluster| {
            let leader = &cluster.running[&cluster.leader()];
            let news = CheckIns::news(&*leader.metadata, Epoch::default());
            let news = leader.runtime.block_on(news).ok()?;
            Some((news.last_video_change, news.hot))
        })
    };
    let before = list(&cluster, None).unwrap();
    let version = before.version();
    assert_eq!(before.hot_videos().count(), 0);
    assert_eq!(news(&cluster), (version, HotList::default()));

    cluster.start([old]);
    cluster.all_know_files();
    assert_eq!(list(&cluster, Some(version)), None);
    assert_eq!(cluster.propose(21, &set(Heat::Hot, 2)), Outcome::HeatSet);
    let hot = list(&cluster, Some(version)).unwrap();
    assert!(hot.version() > version);
    assert_eq!(hot.as_bytes(), before.as_bytes());
    assert_eq!(hot.hot_videos().collect::<Vec<_>>(), [video_id]);
    assert_eq!(made.map(|id| hot.homes(id)), [Homes::Five; 2]);
    assert_eq!(hot.homes(ChunkId::of(b"chunk")), Homes::Three);
    let heard = HotList {
        version: hot.version(),
        videos: [video_id].into(),
    };
    assert_eq!(news(&cluster), (hot.version(), heard));

    let late = cluster.propose(22, &set(Heat::Cool, 1));
    assert_eq!(late, Outcome::OutdatedWindow);
    assert_eq!(list(&cluster, Some(hot.version())), None);
    assert_eq!(cluster.propose(23, &set(Heat::Cool, 3)), Outcome::HeatSet);
    let cool = list(&cluster, Some(hot.version())).unwrap();
    assert_eq!(cool.hot_videos().count(), 0);
    assert_eq!(news(&cluster).1.version, cool.version());
}

/// It would otherwise block every later decision until its time has come.
#[test]
fn a_decision_from_the_future_is_refused_without_an_entry() {
    let cluster = Cluster::started(RARELY);
    cluster.all_know_files();
    let upload = cluster.open_upload(1);
    let video_id = cluster.commit_video(2, &upload, 1);
    let now = Env::real().clock.now();
    let set = |heat, after| Change::SetHot {
        video_id,
        heat,
        window: TimeWindow::of(now.saturating_add(after)),
    };
    let before = cluster.settle();
    let in_an_hour = set(Heat::Hot, Duration::from_hours(1));
    assert_eq!(cluster.propose(3, &in_an_hour), Outcome::WindowAhead);
    assert_eq!(cluster.settle(), before);

    let (now, in_a_minute) = (Duration::ZERO, Duration::from_mins(1));
    // The refused request was not remembered.
    assert_eq!(cluster.propose(3, &set(Heat::Hot, now)), Outcome::HeatSet);
    assert_eq!(cluster.settle().hot_list().videos, [video_id].into());
    let cool = set(Heat::Cool, in_a_minute);
    assert_eq!(cluster.propose(4, &cool), Outcome::HeatSet);
    assert_eq!(cluster.settle().hot_list().videos, BTreeSet::new());
}
