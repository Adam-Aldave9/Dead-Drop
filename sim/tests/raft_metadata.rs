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
use reel_env::{
    Connection, Env,
    sim::{Fault, SimDisk},
};
use reel_meta::{RaftMetadata, RaftMetadataError, RaftSettings};
use reel_rpc::{KnownMap, Services};
use reel_types::{
    Change, ChunkId, Chunks, Metadata, NodeId, Outcome, Reply, RequestId, StoreError,
};

const ROOT: &str = "/data";
const REQUESTS: u8 = 4;

struct NoChunks;

impl Chunks for NoChunks {
    fn put(&self, _: ChunkId, _: Bytes) -> Reply<'_, ()> {
        Box::pin(pending())
    }

    fn get(&self, _: ChunkId) -> Reply<'_, Bytes> {
        Box::pin(pending())
    }

    fn confirm(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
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
    };
    let metadata = RaftMetadata::open(env.clone(), ROOT.into(), settings);
    let metadata = Arc::new(metadata.await.unwrap());
    let services = Services {
        chunks: Arc::new(NoChunks),
        metadata: Arc::clone(&metadata) as Arc<_>,
        check_ins: Arc::clone(&metadata) as Arc<_>,
        raft: Arc::clone(&metadata) as Arc<_>,
        map: Arc::new(KnownMap::new(env.clone())),
    };
    tokio::spawn(reel_rpc::serve(accept(env).await, services, pending()));
    metadata.create_group().await.unwrap();
    while open_upload(&metadata, 0).await.is_err() {
        env.clock.sleep(Duration::from_millis(10)).await;
    }
    metadata
}

async fn open_upload(metadata: &RaftMetadata, request: u8) -> Result<Outcome, StoreError> {
    let request_id = RequestId::from_bytes([request; 16]);
    Metadata::propose(metadata, request_id, Change::OpenUpload).await
}

/// Returns whether the disk failed before all requests were done.
fn survives(calls: u64, fault: Fault) -> bool {
    let mut sim = reel_sim::builder(calls).build();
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
                let stopped = env.timeout(Duration::from_secs(1), metadata.stopped());
                let RaftMetadataError::Stopped(reason) = stopped.await? else {
                    panic!("it only completes once Raft has stopped");
                };
                assert!(matches!(reason, Fatal::StorageError(_)), "{reason:?}");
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
