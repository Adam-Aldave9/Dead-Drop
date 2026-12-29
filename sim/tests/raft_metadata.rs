//! openraft never runs again after a disk error. The node has to notice that, and a restart has
//! to bring back everything that was acknowledged.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    cell::{Cell, RefCell},
    future::pending,
    net::Ipv4Addr,
    path::Path,
    rc::Rc,
    sync::Arc,
    thread,
    time::Duration,
};

use bytes::Bytes;
use futures_util::{Stream, stream};
use openraft::errors::Fatal;
use tokio::sync::Notify;
use video_env::{
    Connection, Env,
    sim::{Fault, SimDisk},
};
use video_meta::{RaftMetadata, RaftMetadataError, RaftSettings, SilenceLimits};
use video_rpc::{CheckIns, KnownMap, MetadataServices, Services};
use video_types::{
    Change, CheckIn, CheckInAnswer, ChunkId, CommandSet, Counters, Epoch, FailureDomain, FileKind,
    GarbageLimits, InstanceId, Metadata, Node, NodeChunks, NodeId, NodeState, Object, Outcome,
    Reply, RequestId, StoreError, VideoFormat,
};

const ROOT: &str = "/data";
const REQUESTS: u8 = 4;

struct NoChunks;

impl NodeChunks for NoChunks {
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

async fn accept(env: &Env) -> impl Stream<Item = Connection> + use<> {
    let address = (Ipv4Addr::UNSPECIFIED, 9000).into();
    let listener = env.network.listen(address).await.unwrap();
    stream::unfold(listener, |listener| async move {
        let (connection, _) = listener.accept().await.unwrap();
        Some((connection, listener))
    })
}

/// Starts a group of one, and waits until it leads.
async fn start(env: &Env) -> Arc<RaftMetadata> {
    let settings = RaftSettings {
        node_id: NodeId::new(1),
        nodes: [(NodeId::new(1), "node:9000".into())].into(),
        snapshot_every: 5_000,
        silence: SilenceLimits::default(),
        garbage: GarbageLimits::default(),
    };
    let metadata = RaftMetadata::open(env.clone(), ROOT.into(), settings);
    let metadata = Arc::new(metadata.await.unwrap());
    let services = Services {
        chunks: Arc::new(NoChunks),
        metadata: Some(MetadataServices::of(&metadata)),
        map: Arc::new(KnownMap::new(env.clone())),
    };
    tokio::spawn(video_rpc::serve(accept(env).await, services, pending()));
    metadata.create_group().await.unwrap();
    while open_upload(&metadata, 0).await.is_err() {
        env.clock.sleep(Duration::from_millis(10)).await;
    }
    metadata
}

/// The leader saves no file before every metadata node has said that it can read the entry.
async fn check_in(env: &Env, metadata: &RaftMetadata) {
    let check_in = CheckIn {
        node_id: NodeId::new(1),
        node: Node {
            instance_id: InstanceId::from_bytes([1; 16]),
            address: "node:9000".into(),
            capacity: 1,
            failure_domain: FailureDomain::new("node"),
            state: NodeState::Up,
            commands: CommandSet::NEWEST,
        },
        epoch: Epoch::default(),
        time: env.clock.now(),
        counters: Counters::default(),
    };
    let answer = CheckIns::check_in(metadata, check_in).await.unwrap();
    assert!(matches!(answer, CheckInAnswer::Accepted(_)), "{answer:?}");
}

async fn open_upload(metadata: &RaftMetadata, request: u8) -> Result<Outcome, StoreError> {
    propose(metadata, request, Change::OpenUpload).await
}

async fn propose(
    metadata: &RaftMetadata,
    request: u8,
    change: Change,
) -> Result<Outcome, StoreError> {
    let request_id = RequestId::from_bytes([request; 16]);
    Metadata::propose(metadata, request_id, change).await
}

/// Waits until Raft has noticed that its disk failed.
async fn assert_stops(env: &Env, metadata: &RaftMetadata) {
    let stopped = env.timeout(Duration::from_secs(1), metadata.stopped());
    let RaftMetadataError::Stopped(reason) = stopped.await.unwrap() else {
        panic!("it only completes once Raft has stopped");
    };
    assert!(matches!(reason, Fatal::StorageError(_)), "{reason:?}");
}

/// Returns whether the disk failed before all requests were done.
fn survives(calls: u64, fault: Fault) -> bool {
    let mut sim = video_sim::builder(calls).build();
    let disk = SimDisk::new();
    let env = Env::simulated(calls, disk.clone());
    let acknowledged = Rc::new(RefCell::new(Vec::new()));
    let (reached, finished) = (Rc::new(Cell::new(false)), Rc::new(Cell::new(false)));
    let ended = Rc::new(Cell::new(false));
    let state = (
        Rc::clone(&acknowledged),
        Rc::clone(&reached),
        Rc::clone(&ended),
    );
    let done = Rc::clone(&finished);
    let host_disk = disk.clone();
    sim.host("node", move || {
        let (env, disk, done) = (env.clone(), host_disk.clone(), Rc::clone(&done));
        let (acknowledged, reached, ended) = state.clone();
        async move {
            if ended.get() {
                let metadata = start(&env).await;
                for (request, outcome) in (1..).zip(acknowledged.take()) {
                    assert_eq!(open_upload(&metadata, request).await.unwrap(), outcome);
                }
                done.set(true);
                return Ok(());
            }
            env.disk.create_dir(Path::new(ROOT))?;
            env.disk.sync_dir(Path::new("/"))?;
            let metadata = start(&env).await;
            disk.break_after(calls, fault);
            for request in 1..=REQUESTS {
                match open_upload(&metadata, request).await {
                    Ok(outcome) => acknowledged.borrow_mut().push(outcome),
                    // The client can repeat the request at another node.
                    Err(StoreError::Unavailable(_)) => break,
                    Err(error) => panic!("{error:?}"),
                }
            }
            if disk.fault_reached() {
                reached.set(true);
                assert_stops(&env, &metadata).await;
            } else {
                assert_eq!(acknowledged.borrow().len(), usize::from(REQUESTS));
            }
            ended.set(true);
            pending().await
        }
    });
    while !ended.get() {
        sim.step().unwrap();
    }
    sim.crash("node");
    disk.repair();
    sim.bounce("node");
    while !finished.get() {
        sim.step().unwrap();
    }
    reached.get()
}

#[test]
fn a_node_whose_disk_fails_stops_and_a_restart_brings_everything_back() {
    thread::scope(|scope| {
        for fault in [Fault::Stop, Fault::FailOnce] {
            scope.spawn(move || {
                let faults = (0..).take_while(|&calls| survives(calls, fault)).count();
                println!("{fault:?}: {faults} disk calls");
                assert!(faults > 10);
            });
        }
    });
}

#[test]
fn a_full_disk_stops_the_node_but_loses_nothing() {
    const ROOM: u64 = 4 * 1024 * 1024;
    let mut sim = video_sim::builder(1)
        .simulation_duration(Duration::from_secs(60))
        .build();
    let acknowledged = Rc::new(RefCell::new(Vec::new()));
    let full = Rc::new(Notify::new());
    let (outcomes, is_full) = (Rc::clone(&acknowledged), Rc::clone(&full));
    sim.host("node", move || {
        let (acknowledged, full) = (Rc::clone(&outcomes), Rc::clone(&is_full));
        async move {
            let earlier = acknowledged.take();
            if !earlier.is_empty() {
                // Someone has made room.
                let metadata = start(&Env::simulated(2, SimDisk::new())).await;
                for (request, (change, outcome)) in (1..).zip(earlier) {
                    let repeated = propose(&metadata, request, change).await;
                    assert_eq!(repeated.unwrap(), outcome);
                }
                full.notify_one();
                return Ok(());
            }
            let env = Env::simulated(1, SimDisk::with_capacity(ROOM));
            env.disk.create_dir(Path::new(ROOT))?;
            env.disk.sync_dir(Path::new("/"))?;
            let metadata = start(&env).await;
            check_in(&env, &metadata).await;
            let mut change = Change::OpenUpload;
            for request in 1.. {
                let Ok(outcome) = propose(&metadata, request, change.clone()).await else {
                    break;
                };
                let next = match &outcome {
                    Outcome::UploadOpened(upload) => Change::CommitVideo {
                        upload_id: upload.id,
                        title: "Talk".into(),
                        name: "talk.mp4".into(),
                        media_type: "video/mp4".into(),
                        kind: FileKind::Video(VideoFormat::Mp4),
                        object: Object::new(5_000, 1, vec![ChunkId::of(b"chunk"); 5_000])?,
                        owner: None,
                    },
                    Outcome::VideoCommitted(_) => Change::OpenUpload,
                    other => panic!("{other:?}"),
                };
                acknowledged.borrow_mut().push((change, outcome));
                change = next;
            }
            assert_stops(&env, &metadata).await;
            assert!(acknowledged.borrow().len() > 2);
            full.notify_one();
            pending().await
        }
    });
    for life in 0..2 {
        let full = Rc::clone(&full);
        sim.client(format!("observer-{life}"), async move {
            full.notified().await;
            Ok(())
        });
        sim.run().unwrap();
        sim.crash("node");
        sim.bounce("node");
    }
}
