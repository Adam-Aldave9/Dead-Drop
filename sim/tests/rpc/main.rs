//! Calls between two nodes over the simulated network, and what happens to a call when either
//! side vanishes.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

mod cluster_chunks;
mod cluster_reads;
mod json_metadata;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    future::pending,
    io::{self, ErrorKind},
    net::Ipv4Addr,
    path::Path,
    pin::Pin,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream, stream::FuturesUnordered};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::Notify,
};
use turmoil::Sim;
use video_env::{
    BoxFuture, Connection, Env,
    sim::{Fault, SimDisk},
};
use video_rpc::{
    CheckIns, Identity, Json, KnownMap, MetadataServices, Raft, RaftError, RaftReply, RemoteChunks,
    RemoteMetadata, RemoteRaft, RpcError, Services,
};
use video_sim::trace;
use video_storage::{ChunkStore, DataDir, Deletion};
use video_types::{
    Change, CheckIn, CheckInAnswer, ChunkId, ClusterMap, Epoch, FileKind, InstanceId, JobReport,
    Jobs, LeaseToken, LeasedJob, LiveList, LiveLists, LogPosition, MAX_CHUNK_SIZE, MAX_CHUNKS,
    Metadata, News, NodeChunks, NodeId, Object, Outcome, OwnerHash, Processing, Reply,
    ReportAnswer, RequestId, StoreError, Timestamp, ToolVersion, Upload, UploadId, Video,
    VideoFormat, VideoId, WorkerId, api::ClusterStatus,
};

use cluster_chunks::assert_unavailable;
use json_metadata::JsonMetadata;

const NODE: &str = "node:9000";
const ROOT: &str = "/data";
const INSTANCE: InstanceId = InstanceId::from_bytes([7; 16]);
const NO_LIMIT: u64 = u64::MAX;
const CALL_TIME: Duration = Duration::from_secs(10);
const TIME_TO_NOTICE: Duration = Duration::from_secs(5);

async fn open_stores(env: &Env, capacity: u64) -> (Arc<ChunkStore>, Arc<JsonMetadata>) {
    match env.disk.create_dir(Path::new(ROOT)) {
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        created => created.unwrap(),
    }
    env.disk.sync_dir(Path::new("/")).unwrap();
    let data_dir = DataDir::open(env.clone(), ROOT.into()).await.unwrap();
    let chunks = ChunkStore::open(data_dir, capacity, Deletion::Off);
    let chunks = chunks.await.unwrap();
    let metadata = JsonMetadata::open(env.clone());
    (Arc::new(chunks), Arc::new(metadata))
}

async fn accept(env: &Env) -> impl Stream<Item = Connection> + use<> {
    let address = (Ipv4Addr::UNSPECIFIED, 9000).into();
    let listener = env.network.listen(address).await.unwrap();
    stream::unfold(listener, |listener| async move {
        let (connection, _) = listener.accept().await.unwrap();
        Some((connection, listener))
    })
}

fn start_node(sim: &mut Sim<'_>, disk: SimDisk, capacity: u64) {
    let env = Env::simulated(1, disk);
    sim.host("node", move || {
        let env = env.clone();
        async move {
            let (chunks, metadata) = open_stores(&env, capacity).await;
            let services = Services {
                chunks,
                metadata: Some(MetadataServices {
                    metadata,
                    check_ins: Arc::new(Silent),
                    live_lists: Arc::new(Silent),
                    jobs: Arc::new(Silent),
                    raft: Arc::new(Echo),
                }),
                map: heard(ClusterMap::default()),
            };
            Ok(video_rpc::serve(accept(&env).await, services, pending()).await?)
        }
    });
}

fn caller() -> Env {
    Env::simulated(2, SimDisk::new())
}

/// Of a node that has just started.
fn no_map() -> Arc<KnownMap> {
    Arc::new(KnownMap::new(caller()))
}

/// Of a node that has this map from the leader.
fn heard(map: ClusterMap) -> Arc<KnownMap> {
    let known = no_map();
    known.hear(News {
        newer_map: Some(map),
        ..News::default()
    });
    known
}

fn identity() -> Identity {
    Identity {
        node_id: NodeId::new(3),
        instance_id: INSTANCE,
        in_group: true,
        time: Timestamp::from_millis(5),
    }
}

/// Answers every message with its name and content, or with a hash if that can be long.
struct Echo;

impl Raft for Echo {
    fn instance_id(&self) -> InstanceId {
        INSTANCE
    }

    fn position(&self) -> LogPosition {
        LogPosition::default()
    }

    fn identify(&self) -> BoxFuture<'_, Result<Identity, RaftError>> {
        Box::pin(async { Ok(identity()) })
    }

    fn append(&self, message: Json) -> RaftReply<'_> {
        Box::pin(async move {
            let content = ChunkId::of(message.read::<String>()?.as_bytes());
            Ok(Json::of(&("append", content))?)
        })
    }

    fn vote(&self, message: Json) -> RaftReply<'_> {
        Box::pin(async move { Ok(Json::of(&("vote", message.read::<String>()?))?) })
    }

    fn pre_vote(&self, message: Json) -> RaftReply<'_> {
        Box::pin(async move { Ok(Json::of(&("pre-vote", message.read::<String>()?))?) })
    }

    fn transfer_leader(&self, _: Json) -> RaftReply<'_> {
        Box::pin(async { Err(RaftError::Stopped("the disk broke".into())) })
    }

    fn install_snapshot(&self, header: Json, data: Bytes) -> RaftReply<'_> {
        Box::pin(async move {
            let header = header.read::<String>()?;
            Ok(Json::of(&(header, ChunkId::of(&data)))?)
        })
    }
}

/// Takes every call and never answers.
struct Silent;

impl NodeChunks for Silent {
    fn put(&self, _: ChunkId, _: Bytes) -> Reply<'_, ()> {
        Box::pin(pending())
    }

    fn get(&self, _: ChunkId) -> Reply<'_, Bytes> {
        Box::pin(pending())
    }

    fn confirm(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        Box::pin(pending())
    }

    fn have(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<bool>> {
        Box::pin(pending())
    }
}

impl LiveLists for Silent {
    fn live_list(&self, _: Option<LogPosition>) -> Reply<'_, Option<LiveList>> {
        Box::pin(pending())
    }
}

impl Jobs for Silent {
    fn keep_leases(
        &self,
        _: WorkerId,
        _: ToolVersion,
        _: BTreeSet<LeaseToken>,
    ) -> Reply<'_, BTreeSet<LeaseToken>> {
        Box::pin(pending())
    }

    fn ask(&self, _: RequestId, _: WorkerId, _: ToolVersion) -> Reply<'_, Option<LeasedJob>> {
        Box::pin(pending())
    }

    fn report(&self, _: RequestId, _: JobReport) -> Reply<'_, ReportAnswer> {
        Box::pin(pending())
    }
}

impl Metadata for Silent {
    fn propose(&self, _: RequestId, _: Change) -> Reply<'_, Outcome> {
        Box::pin(pending())
    }

    fn video(&self, _: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        Box::pin(pending())
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        Box::pin(pending())
    }

    fn processing(&self, _: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        Box::pin(pending())
    }

    fn upload(&self, _: UploadId) -> Reply<'_, Option<Upload>> {
        Box::pin(pending())
    }
}

impl CheckIns for Silent {
    fn check_in(&self, _: CheckIn) -> Reply<'_, CheckInAnswer> {
        Box::pin(pending())
    }

    fn news(&self, _: Epoch) -> Reply<'_, News> {
        Box::pin(pending())
    }

    fn status(&self) -> Reply<'_, ClusterStatus> {
        Box::pin(pending())
    }
}

impl Raft for Silent {
    fn instance_id(&self) -> InstanceId {
        INSTANCE
    }

    fn position(&self) -> LogPosition {
        LogPosition::default()
    }

    fn identify(&self) -> BoxFuture<'_, Result<Identity, RaftError>> {
        Box::pin(pending())
    }

    fn append(&self, _: Json) -> RaftReply<'_> {
        Box::pin(pending())
    }

    fn vote(&self, _: Json) -> RaftReply<'_> {
        Box::pin(pending())
    }

    fn pre_vote(&self, _: Json) -> RaftReply<'_> {
        Box::pin(pending())
    }

    fn transfer_leader(&self, _: Json) -> RaftReply<'_> {
        Box::pin(pending())
    }

    fn install_snapshot(&self, _: Json, _: Bytes) -> RaftReply<'_> {
        Box::pin(pending())
    }
}

fn data(size: usize, seed: u8) -> (ChunkId, Bytes) {
    let data: Bytes = (0..size)
        .map(|n| (n % 251) as u8 ^ (n / 251) as u8 ^ seed)
        .collect();
    (ChunkId::of(&data), data)
}

fn request(number: u8) -> RequestId {
    RequestId::from_bytes([number; 16])
}

const OWNER: OwnerHash = OwnerHash::from_bytes([5; 32]);

fn commit(upload: &Upload, title: &str, chunks: usize) -> Change {
    let chunks = (0..chunks as u32)
        .map(|n| ChunkId::of(&n.to_le_bytes()))
        .collect::<Vec<_>>();
    Change::CommitVideo {
        upload_id: upload.id,
        title: title.into(),
        name: "talk.mp4".into(),
        media_type: "video/mp4".into(),
        kind: FileKind::Video(VideoFormat::Mp4),
        object: Object::new(chunks.len() as u64 * 10, 10, chunks).unwrap(),
        owner: Some(OWNER),
    }
}

async fn open_upload(metadata: &dyn Metadata, request_id: RequestId) -> Upload {
    match metadata.propose(request_id, Change::OpenUpload).await {
        Ok(Outcome::UploadOpened(upload)) => upload,
        other => panic!("{other:?}"),
    }
}

#[track_caller]
fn rpc_error<T: std::fmt::Debug>(result: Result<T, StoreError>) -> RpcError {
    match result {
        Err(StoreError::Unavailable(source) | StoreError::Failed(source)) => {
            *source.downcast().unwrap()
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn chunks_answer_as_if_they_were_local() {
    let mut sim = video_sim::builder(1).build();
    let disk = SimDisk::new();
    let capacity = u64::from(MAX_CHUNK_SIZE) + 100;
    start_node(&mut sim, disk.clone(), capacity);
    let env = caller();
    sim.client("caller", async move {
        let chunks = RemoteChunks::new(env, NODE, no_map())?;
        let (full, full_data) = data(MAX_CHUNK_SIZE as usize, 1);
        let (small, small_data) = data(100, 2);
        let (empty, _) = data(0, 0);
        chunks.put(full, full_data.clone()).await?;
        chunks.put(small, small_data.clone()).await?;
        chunks.put(small, small_data.clone()).await?;
        chunks.put(empty, Bytes::new()).await?;
        assert!(chunks.get(full).await? == full_data);
        assert_eq!(chunks.get(small).await?, small_data);
        assert_eq!(chunks.get(empty).await?, Bytes::new());

        let (other, other_data) = data(1, 3);
        let sizes = chunks.confirm(vec![small, other, full, empty]).await?;
        assert_eq!(sizes, [Some(100), None, Some(MAX_CHUNK_SIZE), Some(0)]);
        assert_eq!(
            chunks.have(vec![small, other, full]).await?,
            [true, false, true]
        );
        assert_eq!(
            chunks.have(vec![small; MAX_CHUNKS]).await?,
            vec![true; MAX_CHUNKS]
        );
        assert_eq!(
            chunks.confirm(vec![small; MAX_CHUNKS]).await?.len(),
            MAX_CHUNKS
        );

        let missing = chunks.get(other).await;
        assert!(matches!(missing, Err(StoreError::NotFound(id)) if id == other));
        let wrong = chunks.put(other, small_data).await;
        assert!(matches!(wrong, Err(StoreError::WrongHash(id)) if id == other));
        let no_room = chunks.put(other, other_data).await;
        assert!(matches!(no_room, Err(StoreError::Full)));
        let (large, large_data) = data(MAX_CHUNK_SIZE as usize + 1, 4);
        let too_large = rpc_error(chunks.put(large, large_data).await);
        assert!(matches!(too_large, RpcError::Malformed(_)), "{too_large:?}");

        disk.break_after(0, Fault::FailOnce);
        let failed = rpc_error(chunks.get(small).await);
        assert!(matches!(failed, RpcError::Failed(_)), "{failed:?}");
        assert!(disk.repair());
        assert_eq!(chunks.get(small).await?.len(), 100);
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn a_chunk_that_was_damaged_on_the_way_is_not_returned() {
    struct Damaged(Bytes);

    impl NodeChunks for Damaged {
        fn put(&self, _: ChunkId, _: Bytes) -> Reply<'_, ()> {
            Box::pin(pending())
        }

        fn get(&self, _: ChunkId) -> Reply<'_, Bytes> {
            Box::pin(async { Ok(self.0.clone()) })
        }

        fn confirm(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn have(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<bool>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    let mut sim = video_sim::builder(1).build();
    let (expected, _) = data(10, 1);
    sim.host("node", || async {
        let services = Services {
            chunks: Arc::new(Damaged(data(10, 2).1)),
            metadata: Some(MetadataServices {
                metadata: Arc::new(Silent),
                check_ins: Arc::new(Silent),
                live_lists: Arc::new(Silent),
                jobs: Arc::new(Silent),
                raft: Arc::new(Silent),
            }),
            map: heard(ClusterMap::default()),
        };
        let connections = accept(&Env::simulated(1, SimDisk::new())).await;
        Ok(video_rpc::serve(connections, services, pending()).await?)
    });
    sim.client("caller", async move {
        let chunks = RemoteChunks::new(caller(), NODE, no_map())?;
        let got = chunks.get(expected).await;
        assert!(matches!(got, Err(StoreError::WrongHash(id)) if id == expected));
        let too_few = rpc_error(chunks.confirm(vec![expected]).await);
        assert!(matches!(too_few, RpcError::Malformed(_)), "{too_few:?}");
        let too_few = rpc_error(chunks.have(vec![expected]).await);
        assert!(matches!(too_few, RpcError::Malformed(_)), "{too_few:?}");
        Ok(())
    });
    sim.run().unwrap();
}

/// Its disk hangs. A write that has begun keeps its data, even after its caller has left.
#[derive(Default)]
struct Stuck(Mutex<Vec<Bytes>>);

impl NodeChunks for Stuck {
    fn put(&self, _: ChunkId, data: Bytes) -> Reply<'_, ()> {
        self.0.lock().unwrap().push(data);
        Box::pin(pending())
    }

    fn get(&self, _: ChunkId) -> Reply<'_, Bytes> {
        Box::pin(pending())
    }

    fn confirm(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        Box::pin(pending())
    }

    fn have(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<bool>> {
        Box::pin(pending())
    }
}

#[test]
fn a_node_whose_disk_hangs_keeps_only_so_many_chunks_in_memory() {
    const WRITES: usize = 32;
    let mut sim = video_sim::builder(1)
        .simulation_duration(Duration::from_secs(60))
        .build();
    let stuck = Arc::new(Stuck::default());
    let kept = Arc::clone(&stuck);
    sim.host("node", move || {
        let chunks = Arc::clone(&stuck);
        async move {
            let services = Services {
                chunks,
                metadata: Some(MetadataServices {
                    metadata: Arc::new(Silent),
                    check_ins: Arc::new(Silent),
                    live_lists: Arc::new(Silent),
                    jobs: Arc::new(Silent),
                    raft: Arc::new(Silent),
                }),
                map: heard(ClusterMap::default()),
            };
            let connections = accept(&Env::simulated(1, SimDisk::new())).await;
            Ok(video_rpc::serve(connections, services, pending()).await?)
        }
    });
    sim.client("caller", async move {
        let env = caller();
        let chunks = RemoteChunks::new(env.clone(), NODE, no_map())?;
        let (id, data) = data(1_000, 1);
        let give_up = async |writes: usize| {
            let writes = (0..writes).map(|_| chunks.put(id, data.clone()));
            let mut writes = writes.collect::<FuturesUnordered<_>>();
            while let Some(written) = writes.next().await {
                assert!(matches!(rpc_error(written), RpcError::TooSlow(_)));
            }
        };
        give_up(WRITES - 1).await;
        assert_eq!(kept.0.lock().unwrap().len(), WRITES - 1);
        for _ in 0..2 {
            give_up(WRITES).await;
            assert_eq!(kept.0.lock().unwrap().len(), WRITES);
        }

        // The disk works again, once the node knows that nobody waits any more.
        env.clock.sleep(Duration::from_secs(1)).await;
        kept.0.lock().unwrap().clear();
        give_up(1).await;
        assert_eq!(kept.0.lock().unwrap().len(), 1);
        Ok(())
    });
    sim.run().unwrap();
}

fn map_of(epoch: u64) -> ClusterMap {
    ClusterMap {
        epoch: Epoch::new(epoch),
        ..ClusterMap::default()
    }
}

/// Starts a node with this map, and runs the test on another machine.
fn call_with_maps(node: Arc<KnownMap>, test: impl AsyncFnOnce(Env) + 'static) {
    let mut sim = video_sim::builder(1).build();
    let env = Env::simulated(1, SimDisk::new());
    sim.host("node", move || {
        let (env, map) = (env.clone(), Arc::clone(&node));
        async move {
            let (chunks, metadata) = open_stores(&env, NO_LIMIT).await;
            let services = Services {
                chunks,
                metadata: Some(MetadataServices {
                    metadata,
                    check_ins: Arc::new(Silent),
                    live_lists: Arc::new(Silent),
                    jobs: Arc::new(Silent),
                    raft: Arc::new(Silent),
                }),
                map,
            };
            Ok(video_rpc::serve(accept(&env).await, services, pending()).await?)
        }
    });
    sim.client("caller", async move {
        test(caller()).await;
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn a_caller_with_an_old_map_gets_the_new_one_in_one_round_trip() {
    call_with_maps(heard(map_of(2)), async |env| {
        for size in [100, MAX_CHUNK_SIZE as usize] {
            let map = no_map();
            map.learn(map_of(1));
            let chunks = RemoteChunks::new(env.clone(), NODE, Arc::clone(&map)).unwrap();
            let (id, data) = data(size, 1);
            let refused = rpc_error(chunks.put(id, data.clone()).await);
            assert!(matches!(refused, RpcError::OldMap), "{refused:?}");
            assert_eq!(*map.current(), map_of(2));
            assert_eq!(chunks.confirm(vec![id]).await.unwrap(), [None]);
            chunks.put(id, data).await.unwrap();

            let map = no_map();
            let chunks = RemoteChunks::new(env.clone(), NODE, Arc::clone(&map)).unwrap();
            let refused = rpc_error(chunks.confirm(vec![id]).await);
            assert!(matches!(refused, RpcError::OldMap), "{refused:?}");
            assert_eq!(*map.current(), map_of(2));
            let stored = chunks.confirm(vec![id]).await.unwrap();
            assert_eq!(stored, [Some(size as u32)]);
        }
    });
}

/// h2 would remember a call that it resets for 5 seconds of real time, which no seed controls.
#[test]
fn a_node_resets_no_call_when_it_refuses_an_old_map() {
    let frames = trace::logged("off,h2::codec=debug", || {
        call_with_maps(heard(map_of(2)), async |env| {
            let chunks = RemoteChunks::new(env, NODE, no_map()).unwrap();
            let (id, data) = data(MAX_CHUNK_SIZE as usize, 1);
            let refused = rpc_error(chunks.put(id, data).await);
            assert!(matches!(refused, RpcError::OldMap), "{refused:?}");
        });
    });
    let count = |kind: &str| frames.iter().filter(|frame| frame.contains(kind)).count();
    assert!(count("frame=Data") > 0, "{frames:#?}");
    assert_eq!(count("frame=Reset"), 0, "{frames:#?}");
}

#[test]
fn a_node_with_an_old_map_fetches_the_new_one_before_it_answers() {
    let nodes = heard(map_of(1));
    let fetched = Arc::clone(&nodes);
    call_with_maps(nodes, async move |env| {
        let map = no_map();
        map.learn(map_of(2));
        let chunks = RemoteChunks::new(env.clone(), NODE, map).unwrap();
        let (id, data) = data(100, 1);

        // Nobody fetches the map, as if there were no leader.
        let start = env.clock.instant();
        let refused = chunks.put(id, data.clone()).await;
        assert!(
            matches!(refused, Err(StoreError::Unavailable(_))),
            "{refused:?}"
        );
        let waited = env.clock.instant() - start;
        assert!(waited < Duration::from_secs(4), "{waited:?}");

        // The node still remembers that somebody named a newer map.
        let fetch = async {
            fetched.outdated().await;
            env.clock.sleep(Duration::from_millis(500)).await;
            fetched.learn(map_of(2));
        };
        let start = env.clock.instant();
        let (put, ()) = tokio::join!(chunks.put(id, data), fetch);
        put.unwrap();
        assert!(env.clock.instant() - start >= Duration::from_millis(500));
        assert_eq!(chunks.confirm(vec![id]).await.unwrap(), [Some(100)]);
    });
}

/// Its map may be older than the one that it acted on before.
#[test]
fn a_node_that_has_just_started_only_reads_until_it_hears_from_the_leader() {
    let nodes = no_map();
    nodes.learn(map_of(1));
    let restarted = Arc::clone(&nodes);
    call_with_maps(nodes, async move |env| {
        let map = heard(map_of(1));
        let chunks = RemoteChunks::new(env.clone(), NODE, Arc::clone(&map)).unwrap();
        let (id, data) = data(100, 1);
        assert_unavailable(chunks.put(id, data.clone()).await);
        assert_unavailable(chunks.confirm(vec![id]).await);
        let start = env.clock.instant();
        let missing = chunks.get(id).await;
        assert!(matches!(missing, Err(StoreError::NotFound(_))));
        assert_eq!(chunks.have(vec![id]).await.unwrap(), [false]);
        assert!(env.clock.instant() - start < Duration::from_millis(500));

        // It learns of its real map only now, and the caller has the older one.
        let news = async {
            restarted.outdated().await;
            restarted.hear(News {
                newer_map: Some(map_of(2)),
                ..News::default()
            });
        };
        let (refused, ()) = tokio::join!(chunks.put(id, data.clone()), news);
        let refused = rpc_error(refused);
        assert!(matches!(refused, RpcError::OldMap), "{refused:?}");
        assert_eq!(*map.current(), map_of(2));
        chunks.put(id, data).await.unwrap();
        assert_eq!(chunks.confirm(vec![id]).await.unwrap(), [Some(100)]);
    });
}

#[test]
fn a_read_is_answered_whatever_map_either_side_has() {
    for (nodes_epoch, callers_epoch) in [(1, 2), (2, 1), (2, 2)] {
        let nodes = heard(map_of(nodes_epoch));
        let shared = Arc::clone(&nodes);
        call_with_maps(nodes, async move |env| {
            let (id, data) = data(100, 1);
            let writer = RemoteChunks::new(env.clone(), NODE, shared).unwrap();
            writer.put(id, data.clone()).await.unwrap();

            let map = no_map();
            map.learn(map_of(callers_epoch));
            let chunks = RemoteChunks::new(env.clone(), NODE, Arc::clone(&map)).unwrap();
            assert_eq!(chunks.get(id).await.unwrap(), data);
            let told = env.timeout(Duration::from_millis(1), map.outdated()).await;
            assert_eq!(told.is_ok(), nodes_epoch > callers_epoch);
        });
    }
}

#[test]
fn metadata_answers_as_if_it_were_local() {
    let mut sim = video_sim::builder(1).build();
    let disk = SimDisk::new();
    start_node(&mut sim, disk.clone(), NO_LIMIT);
    sim.client("caller", async move {
        let metadata = RemoteMetadata::new(caller(), NODE)?;
        assert_eq!(metadata.videos().await?, []);
        let upload = open_upload(&metadata, request(1)).await;
        assert_eq!(open_upload(&metadata, request(1)).await, upload);
        assert_eq!(metadata.upload(upload.id).await?, Some(upload.clone()));
        let unknown = UploadId::from_bytes([9; 16]);
        assert_eq!(metadata.upload(unknown).await?, None);

        // Together these are larger than the 4 MiB that tonic allows for one message.
        let mut ids = Vec::new();
        for number in 0..8 {
            let upload = open_upload(&metadata, request(10 + number)).await;
            let change = commit(&upload, &format!("Video {number}"), MAX_CHUNKS);
            let committed = metadata
                .propose(request(20 + number), change.clone())
                .await?;
            let Outcome::VideoCommitted(id) = committed else {
                panic!("{committed:?}");
            };
            let Change::CommitVideo { object, .. } = change else {
                panic!("{change:?}");
            };
            let video = metadata.video(id).await?.unwrap();
            assert_eq!((video.id, &video.original), (id, &object));
            assert_eq!(video.title, format!("Video {number}"));
            assert_eq!(video.media_type, "video/mp4");
            assert_eq!(video.owner, Some(OWNER));
            ids.push(id);
        }
        let mut listed: Vec<_> = metadata.videos().await?.iter().map(|v| v.id).collect();
        listed.sort();
        ids.sort();
        assert_eq!(listed, ids);
        assert_eq!(metadata.video(VideoId::from_bytes([9; 16])).await?, None);

        let expired = Upload {
            id: unknown,
            deadline: upload.deadline,
        };
        let refused = metadata.propose(request(2), commit(&expired, "Video", 1));
        assert_eq!(refused.await?, Outcome::NoSuchUpload);

        disk.break_after(0, Fault::FailOnce);
        let failed = metadata.propose(request(3), Change::OpenUpload).await;
        let failed = rpc_error(failed);
        assert!(matches!(failed, RpcError::Failed(_)), "{failed:?}");
        Ok(())
    });
    sim.run().unwrap();
}

struct FixedList(LiveList);

impl LiveLists for FixedList {
    fn live_list(&self, known: Option<LogPosition>) -> Reply<'_, Option<LiveList>> {
        let is_known = known == Some(self.0.version());
        Box::pin(async move { Ok((!is_known).then(|| self.0.clone())) })
    }
}

/// The largest takes four messages, and the last of them is full.
#[test]
fn a_list_of_live_chunks_of_any_size_arrives_as_it_was_sent() {
    for size in [0, 1, 8_192, 8_193, 32_768_u32] {
        let mut sim = video_sim::builder(1).build();
        let ids = (0..size).map(|number| ChunkId::of(&number.to_le_bytes()));
        let list = LiveList::new(LogPosition::new(7), ids.clone().collect());
        // None of a video, some of it or all of it can be on the list.
        let hot = [(1, 0), (2, size / 2), (3, size)].map(|(byte, count)| {
            let chunks = ids.clone().take(count as usize).collect();
            (VideoId::from_bytes([byte; 16]), chunks)
        });
        let list = list.with_hot(hot.into());
        let expected = list.clone();
        sim.host("node", move || {
            let list = list.clone();
            async move {
                let services = Services {
                    chunks: Arc::new(Silent),
                    metadata: Some(MetadataServices {
                        metadata: Arc::new(Silent),
                        check_ins: Arc::new(Silent),
                        live_lists: Arc::new(FixedList(list)),
                        jobs: Arc::new(Silent),
                        raft: Arc::new(Silent),
                    }),
                    map: heard(ClusterMap::default()),
                };
                let connections = accept(&caller()).await;
                Ok(video_rpc::serve(connections, services, pending()).await?)
            }
        });
        sim.client("caller", async move {
            let metadata = RemoteMetadata::new(caller(), NODE)?;
            for known in [
                None,
                Some(LogPosition::new(6)),
                Some(LogPosition::default()),
            ] {
                let list = metadata.live_list(known).await?;
                assert!(list.as_ref() == Some(&expected), "{size} {known:?}");
            }
            let known = Some(LogPosition::new(7));
            assert_eq!(metadata.live_list(known).await?, None);
            Ok(())
        });
        sim.run().unwrap();
    }
}

#[test]
fn raft_messages_arrive_as_they_were_sent() {
    let mut sim = video_sim::builder(1).build();
    start_node(&mut sim, SimDisk::new(), NO_LIMIT);
    sim.client("caller", async {
        let raft = RemoteRaft::new(caller(), NODE)?;
        let limit = Duration::from_secs(1);
        let message = |text: &str| Json::of(&text).unwrap();
        let echo = |name: &str, text: &str| Json::of(&(name, text)).unwrap();
        assert_eq!(raft.identify(limit).await?, identity());
        assert_eq!(
            raft.vote(INSTANCE, message("b"), limit).await?,
            echo("vote", "b")
        );
        let pre_vote = raft.pre_vote(INSTANCE, message("c"), limit).await?;
        assert_eq!(pre_vote, echo("pre-vote", "c"));

        // tonic allows only 4 MiB by default.
        for size in [1, 5_000_000] {
            let text = "a".repeat(size);
            let answer = raft.append(INSTANCE, message(&text), limit * 10).await?;
            assert_eq!(
                answer.read::<(String, ChunkId)>()?,
                ("append".into(), ChunkId::of(text.as_bytes()))
            );
        }

        for size in [0, 5_000_000] {
            let (hash, data) = data(size, 0);
            let installed = raft.install_snapshot(INSTANCE, message("d"), data, limit * 10);
            assert_eq!(
                installed.await?.read::<(String, ChunkId)>()?,
                ("d".into(), hash)
            );
        }

        let stopped = raft.transfer_leader(INSTANCE, message("e"), limit).await;
        assert!(matches!(stopped, Err(RpcError::Failed(_))), "{stopped:?}");
        let unreadable = raft.append(INSTANCE, Json::of(&1)?, limit).await;
        assert!(
            matches!(unreadable, Err(RpcError::Failed(_))),
            "{unreadable:?}"
        );
        Ok(())
    });
    sim.run().unwrap();
}

/// Fails the test if any message gets this far.
struct Unreached;

impl Raft for Unreached {
    fn instance_id(&self) -> InstanceId {
        INSTANCE
    }

    fn position(&self) -> LogPosition {
        LogPosition::default()
    }

    fn identify(&self) -> BoxFuture<'_, Result<Identity, RaftError>> {
        panic!("only messages are sent")
    }

    fn append(&self, _: Json) -> RaftReply<'_> {
        panic!("append for another instance")
    }

    fn vote(&self, _: Json) -> RaftReply<'_> {
        panic!("vote for another instance")
    }

    fn pre_vote(&self, _: Json) -> RaftReply<'_> {
        panic!("pre-vote for another instance")
    }

    fn transfer_leader(&self, _: Json) -> RaftReply<'_> {
        panic!("transfer for another instance")
    }

    fn install_snapshot(&self, _: Json, _: Bytes) -> RaftReply<'_> {
        panic!("snapshot for another instance")
    }
}

#[test]
fn a_raft_message_for_another_instance_is_refused() {
    let mut sim = video_sim::builder(1).build();
    sim.host("node", || async {
        let services = Services {
            chunks: Arc::new(Silent),
            metadata: Some(MetadataServices {
                metadata: Arc::new(Silent),
                check_ins: Arc::new(Silent),
                live_lists: Arc::new(Silent),
                jobs: Arc::new(Silent),
                raft: Arc::new(Unreached),
            }),
            map: heard(ClusterMap::default()),
        };
        let connections = accept(&Env::simulated(1, SimDisk::new())).await;
        Ok(video_rpc::serve(connections, services, pending()).await?)
    });
    sim.client("caller", async {
        let raft = RemoteRaft::new(caller(), NODE)?;
        let old = InstanceId::from_bytes([8; 16]);
        let message = Json::of(&"a")?;
        let (_, snapshot) = data(1_000_000, 1);
        for result in [
            raft.append(old, message.clone(), CALL_TIME).await,
            raft.vote(old, message.clone(), CALL_TIME).await,
            raft.pre_vote(old, message.clone(), CALL_TIME).await,
            raft.transfer_leader(old, message.clone(), CALL_TIME).await,
            raft.install_snapshot(old, message, snapshot, CALL_TIME)
                .await,
        ] {
            let Err(RpcError::Failed(refusal)) = result else {
                panic!("{result:?}");
            };
            assert!(refusal.message().contains(&old.to_string()), "{refusal:?}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// Counts the bytes that arrive.
struct Counted {
    stream: Connection,
    arrived: Arc<AtomicUsize>,
}

impl AsyncRead for Counted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buffer.filled().len();
        let read = Pin::new(&mut self.stream).poll_read(context, buffer);
        let arrived = buffer.filled().len() - before;
        self.arrived.fetch_add(arrived, Ordering::Relaxed);
        read
    }
}

impl AsyncWrite for Counted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(context, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }
}

#[test]
fn a_snapshot_for_another_instance_is_refused_only_once_it_has_arrived() {
    let mut sim = video_sim::builder(1).build();
    let arrived = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&arrived);
    sim.host("node", move || {
        let counter = Arc::clone(&counter);
        async move {
            let services = Services {
                chunks: Arc::new(Silent),
                metadata: Some(MetadataServices {
                    metadata: Arc::new(Silent),
                    check_ins: Arc::new(Silent),
                    live_lists: Arc::new(Silent),
                    jobs: Arc::new(Silent),
                    raft: Arc::new(Unreached),
                }),
                map: heard(ClusterMap::default()),
            };
            let connections = accept(&Env::simulated(1, SimDisk::new())).await;
            let counted = connections.map(move |stream| {
                let arrived = Arc::clone(&counter);
                Box::new(Counted { stream, arrived }) as Connection
            });
            Ok(video_rpc::serve(counted, services, pending()).await?)
        }
    });
    sim.client("caller", async move {
        let raft = RemoteRaft::new(caller(), NODE)?;
        let (_, snapshot) = data(1_000_000, 1);
        let (old, size) = (InstanceId::from_bytes([8; 16]), snapshot.len());
        let refused = raft.install_snapshot(old, Json::of(&"a")?, snapshot, CALL_TIME);
        assert!(matches!(refused.await, Err(RpcError::Failed(_))));
        let arrived = arrived.load(Ordering::Relaxed);
        assert!(arrived > size, "{arrived} bytes of {size}");
        Ok(())
    });
    sim.run().unwrap();
}

#[derive(Debug, Clone, Copy)]
enum Vanish {
    /// The caller's machine closes its connections.
    Crash,
    /// Nothing arrives any more, not even that the caller is gone.
    Silence,
}

/// The caller vanishes this long after it began to send a full chunk.
fn vanish_while_sending(vanish: Vanish, after: Duration) -> bool {
    let mut sim = video_sim::builder(1)
        .simulation_duration(Duration::from_secs(30))
        .build();
    let stop = Rc::new(Notify::new());
    let stopped = Rc::new(Cell::new(false));
    let (stopping, output) = (Rc::clone(&stop), Rc::clone(&stopped));
    let env = Env::simulated(1, SimDisk::new());
    sim.host("node", move || {
        let (env, stopping, output) = (env.clone(), Rc::clone(&stopping), Rc::clone(&output));
        async move {
            let (chunks, metadata) = open_stores(&env, NO_LIMIT).await;
            let services = Services {
                chunks,
                metadata: Some(MetadataServices {
                    metadata,
                    check_ins: Arc::new(Silent),
                    live_lists: Arc::new(Silent),
                    jobs: Arc::new(Silent),
                    raft: Arc::new(Silent),
                }),
                map: heard(ClusterMap::default()),
            };
            let connections = accept(&env).await;
            video_rpc::serve(connections, services, stopping.notified()).await?;
            output.set(true);
            Ok(())
        }
    });

    let sending = Rc::new(Cell::new(false));
    let started = Rc::clone(&sending);
    let (half_sent, chunk) = data(MAX_CHUNK_SIZE as usize, 1);
    sim.host("caller", move || {
        let (started, chunk) = (Rc::clone(&started), chunk.clone());
        async move {
            let chunks = RemoteChunks::new(caller(), NODE, no_map())?;
            chunks.confirm(Vec::new()).await?;
            started.set(true);
            // This fails if only the network is gone.
            let _ = chunks.put(half_sent, chunk).await;
            pending().await
        }
    });
    while !sending.get() {
        sim.step().unwrap();
    }
    let start = sim.elapsed();
    while sim.elapsed() < start + after {
        sim.step().unwrap();
    }
    match vanish {
        Vanish::Crash => sim.crash("caller"),
        Vanish::Silence => sim.partition("caller", "node"),
    }

    let stored = Rc::new(Cell::new(false));
    let found = Rc::clone(&stored);
    sim.client("other", async move {
        let env = Env::simulated(3, SimDisk::new());
        let chunks = RemoteChunks::new(env.clone(), NODE, no_map())?;
        let (small, small_data) = data(100, 2);
        chunks.put(small, small_data.clone()).await?;
        assert_eq!(chunks.get(small).await?, small_data);
        let sizes = chunks.confirm(vec![half_sent]).await?;
        found.set(sizes == [Some(MAX_CHUNK_SIZE)]);
        assert!(found.get() || sizes == [None]);

        drop(chunks);
        stop.notify_one();
        // The node only stops once no call is left.
        env.clock.sleep(TIME_TO_NOTICE).await;
        assert!(stopped.get());
        Ok(())
    });
    sim.run().unwrap();
    stored.get()
}

#[test]
fn a_caller_that_vanishes_halfway_leaves_nothing_behind() {
    for vanish in [Vanish::Crash, Vanish::Silence] {
        let mut stored = Vec::new();
        for after in (0..=1_000).step_by(50).map(Duration::from_millis) {
            println!("{vanish:?} after {after:?}");
            stored.push(vanish_while_sending(vanish, after));
        }
        println!("{stored:?}");
        assert!(stored.is_sorted(), "{stored:?}");
        assert!(!stored[0] && stored[stored.len() - 1], "{stored:?}");
    }
}

#[test]
fn a_node_that_never_answers_fails_each_call_in_time() {
    let mut sim = video_sim::builder(1)
        .simulation_duration(Duration::from_secs(60))
        .build();
    sim.host("node", || async {
        let services = Services {
            chunks: Arc::new(Silent),
            metadata: Some(MetadataServices {
                metadata: Arc::new(Silent),
                check_ins: Arc::new(Silent),
                live_lists: Arc::new(Silent),
                jobs: Arc::new(Silent),
                raft: Arc::new(Silent),
            }),
            map: heard(ClusterMap::default()),
        };
        let connections = accept(&Env::simulated(1, SimDisk::new())).await;
        Ok(video_rpc::serve(connections, services, pending()).await?)
    });
    sim.client("caller", async {
        let env = caller();
        let chunks = RemoteChunks::new(env.clone(), NODE, no_map())?;
        let metadata = RemoteMetadata::new(env.clone(), NODE)?;
        let raft = RemoteRaft::new(env.clone(), NODE)?;
        let (id, chunk) = data(1_000_000, 1);
        let video = VideoId::from_bytes([1; 16]);
        let upload = UploadId::from_bytes([1; 16]);

        let start = env.clock.instant();
        let (put, get, confirm, propose, video, videos, upload) = tokio::join!(
            chunks.put(id, chunk.clone()),
            chunks.get(id),
            chunks.confirm(vec![id]),
            metadata.propose(request(1), Change::OpenUpload),
            metadata.video(video),
            metadata.videos(),
            metadata.upload(upload),
        );
        for error in [
            rpc_error(put),
            rpc_error(get),
            rpc_error(confirm),
            rpc_error(propose),
            rpc_error(video),
            rpc_error(videos),
            rpc_error(upload),
        ] {
            assert!(matches!(error, RpcError::TooSlow(_)), "{error:?}");
        }
        assert_eq!((env.clock.instant() - start).as_secs(), CALL_TIME.as_secs());

        let start = env.clock.instant();
        let limit = Duration::from_millis(300);
        let message = Json::of(&())?;
        let (identified, append, vote, pre_vote, transfer, install) = tokio::join!(
            raft.identify(limit),
            raft.append(INSTANCE, message.clone(), limit),
            raft.vote(INSTANCE, message.clone(), limit),
            raft.pre_vote(INSTANCE, message.clone(), limit),
            raft.transfer_leader(INSTANCE, message.clone(), limit),
            raft.install_snapshot(INSTANCE, message, chunk, limit),
        );
        assert!(matches!(identified, Err(RpcError::TooSlow(_))));
        for result in [append, vote, pre_vote, transfer, install] {
            assert!(matches!(result, Err(RpcError::TooSlow(_))), "{result:?}");
        }
        assert_eq!((env.clock.instant() - start).as_millis(), limit.as_millis());
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn a_node_that_went_silent_is_noticed_in_5_seconds() {
    let mut sim = video_sim::builder(1).build();
    start_node(&mut sim, SimDisk::new(), NO_LIMIT);
    sim.client("caller", async {
        let env = caller();
        let raft = RemoteRaft::new(env.clone(), NODE)?;
        let chunks = RemoteChunks::new(env.clone(), NODE, no_map())?;
        let message = Json::of(&"a")?;
        raft.append(INSTANCE, message.clone(), CALL_TIME).await?;
        chunks.confirm(Vec::new()).await?;

        turmoil::partition("caller", "node");
        let start = env.clock.instant();
        let lost = raft.append(INSTANCE, message.clone(), CALL_TIME).await;
        assert!(matches!(lost, Err(RpcError::Connection(_))), "{lost:?}");
        let waited = env.clock.instant() - start;
        assert!(waited <= TIME_TO_NOTICE, "{waited:?}");

        // Now the connection cannot even open.
        let start = env.clock.instant();
        rpc_error(chunks.confirm(Vec::new()).await);
        assert!(env.clock.instant() - start <= CALL_TIME);

        turmoil::repair("caller", "node");
        raft.append(INSTANCE, message, CALL_TIME).await?;
        chunks.confirm(Vec::new()).await?;
        Ok(())
    });
    sim.run().unwrap();
}

/// Commits a video but keeps the first answer to itself.
struct LosesAnAnswer {
    metadata: Arc<JsonMetadata>,
    commits: Arc<Mutex<Vec<RequestId>>>,
}

impl Metadata for LosesAnAnswer {
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome> {
        Box::pin(async move {
            let is_commit = matches!(change, Change::CommitVideo { .. });
            let outcome = self.metadata.propose(request_id, change).await;
            if is_commit {
                let earlier = {
                    let mut commits = self.commits.lock().unwrap();
                    commits.push(request_id);
                    commits.len() - 1
                };
                if earlier == 0 {
                    pending::<()>().await;
                }
            }
            outcome
        })
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        self.metadata.video(id)
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        self.metadata.videos()
    }

    fn processing(&self, id: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        self.metadata.processing(id)
    }

    fn upload(&self, id: UploadId) -> Reply<'_, Option<Upload>> {
        self.metadata.upload(id)
    }
}

#[test]
fn a_request_that_is_repeated_after_a_restart_is_applied_once() {
    let mut sim = video_sim::builder(1).build();
    let commits = Arc::new(Mutex::new(Vec::new()));
    let (env, seen) = (Env::simulated(1, SimDisk::new()), Arc::clone(&commits));
    sim.host("node", move || {
        let (env, commits) = (env.clone(), Arc::clone(&seen));
        async move {
            let (chunks, metadata) = open_stores(&env, NO_LIMIT).await;
            let services = Services {
                chunks,
                metadata: Some(MetadataServices {
                    metadata: Arc::new(LosesAnAnswer { metadata, commits }),
                    check_ins: Arc::new(Silent),
                    live_lists: Arc::new(Silent),
                    jobs: Arc::new(Silent),
                    raft: Arc::new(Silent),
                }),
                map: heard(ClusterMap::default()),
            };
            Ok(video_rpc::serve(accept(&env).await, services, pending()).await?)
        }
    });
    let committed = Rc::new(RefCell::new(None));
    let output = Rc::clone(&committed);
    sim.client("caller", async move {
        let metadata = RemoteMetadata::new(caller(), NODE)?;
        let upload = open_upload(&metadata, request(1)).await;
        let outcome = metadata.propose(request(2), commit(&upload, "Video", 1));
        let outcome = outcome.await?;
        let videos = metadata.videos().await?;
        assert_eq!(videos.len(), 1);
        assert_eq!(outcome, Outcome::VideoCommitted(videos[0].id));
        *output.borrow_mut() = Some(outcome);
        Ok(())
    });

    while commits.lock().unwrap().is_empty() {
        sim.step().unwrap();
    }
    sim.bounce("node");
    sim.run().unwrap();
    assert!(committed.borrow().is_some());
    assert_eq!(*commits.lock().unwrap(), [request(2), request(2)]);
}

#[test]
fn a_call_is_tried_twice_and_a_raft_message_once() {
    let mut sim = video_sim::builder(1).build();
    let accepted = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&accepted);
    sim.host("node", move || {
        let count = Arc::clone(&count);
        async move {
            let env = Env::simulated(1, SimDisk::new());
            let address = (Ipv4Addr::UNSPECIFIED, 9000).into();
            let listener = env.network.listen(address).await?;
            loop {
                drop(listener.accept().await?);
                count.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
    sim.client("caller", async move {
        let chunks = RemoteChunks::new(caller(), NODE, no_map())?;
        let cut = rpc_error(chunks.confirm(Vec::new()).await);
        assert!(matches!(cut, RpcError::Connection(_)), "{cut:?}");
        assert_eq!(accepted.swap(0, Ordering::Relaxed), 2);

        let raft = RemoteRaft::new(caller(), NODE)?;
        let cut = raft.append(INSTANCE, Json::of(&())?, CALL_TIME).await;
        assert!(matches!(cut, Err(RpcError::Connection(_))), "{cut:?}");
        assert_eq!(accepted.load(Ordering::Relaxed), 1);
        Ok(())
    });
    sim.run().unwrap();
}
