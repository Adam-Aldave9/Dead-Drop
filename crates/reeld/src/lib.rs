//! A Reel node, built from the roles it runs.

mod listener;

use std::{
    collections::BTreeMap, future::pending, io, net::SocketAddr, path::PathBuf, pin::pin,
    sync::Arc, time::Duration,
};

use anyhow::{Context, anyhow};
use axum::Router;
use reel_env::Env;
use reel_meta::{GroupMetadata, Profile, RaftMetadata, RaftSettings};
use reel_rpc::{ClusterChunks, KnownMap, Services};
use reel_storage::{ChunkStore, DataDir};
use reel_types::{FailureDomain, NodeId};
use tokio::sync::oneshot;
use tracing::{info, warn};

use listener::NodeListener;

/// How long open streams may go on after a shutdown begins.
const TIME_TO_FINISH: Duration = Duration::from_secs(10);
/// How long the calls of other nodes may go on after that.
const TIME_FOR_CALLS: Duration = Duration::from_secs(3);

pub struct Config {
    pub node_id: NodeId,
    /// The gRPC address of each node that keeps metadata. Every node needs the same list, and is
    /// on it.
    pub metadata_nodes: BTreeMap<NodeId, String>,
    /// Where to serve HTTP.
    pub listen: SocketAddr,
    /// Where to serve the other nodes.
    pub grpc_listen: SocketAddr,
    /// Must exist already.
    pub data_dir: PathBuf,
    /// The most bytes of chunks to keep.
    pub capacity: u64,
    /// The size of every part of an upload but the last.
    pub part_size: u32,
    /// How many changes to the metadata go by between two snapshots.
    pub snapshot_every: u64,
}

/// Runs a node until `shutdown` completes, or until it can no longer save metadata.
pub async fn run(
    env: Env,
    config: Config,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let node_id = config.node_id;
    let address = config.metadata_nodes.get(&node_id);
    let profile = Profile {
        address: address
            .with_context(|| format!("node {node_id} is not one of the metadata nodes"))?
            .clone(),
        capacity: config.capacity,
        failure_domain: FailureDomain::new(format!("node-{node_id}")),
    };

    let data_dir = DataDir::open(env.clone(), config.data_dir.clone())
        .await
        .with_context(|| format!("cannot use {}", config.data_dir.display()))?;
    // The chunk store keeps the folder locked, for the metadata as well.
    let store = ChunkStore::open(data_dir, config.capacity)
        .await
        .context("cannot open the chunk store")?;
    let settings = RaftSettings {
        node_id,
        nodes: config.metadata_nodes,
        snapshot_every: config.snapshot_every,
    };
    let metadata = RaftMetadata::open(env.clone(), config.data_dir, settings)
        .await
        .context("cannot open the metadata")?;
    let metadata = Arc::new(metadata);
    let group = Arc::new(GroupMetadata::new(Arc::clone(&metadata))?);
    let map = Arc::new(KnownMap::new(env.clone()));
    let chunks = Arc::new(ClusterChunks::new(env.clone(), Arc::clone(&map)));

    let grpc_listener = NodeListener::bind(&env, config.grpc_listen).await?;
    let http_listener = NodeListener::bind(&env, config.listen).await?;
    info!(address = %grpc_listener.address()?, "listening for other nodes");
    info!(address = %http_listener.address()?, "listening");

    let services = Services {
        chunks: Arc::new(store.clone()),
        metadata: Arc::clone(&metadata) as Arc<_>,
        check_ins: Arc::clone(&metadata) as Arc<_>,
        raft: Arc::clone(&metadata) as Arc<_>,
        map: Arc::clone(&map),
    };
    let (stop_grpc, grpc_stopped) = oneshot::channel::<()>();
    let mut grpc = pin!(reel_rpc::serve(
        grpc_listener.connections(),
        services,
        async {
            let _ = grpc_stopped.await;
        }
    ));
    let router = reel_gateway::router(
        env.clone(),
        Arc::clone(&chunks) as Arc<_>,
        Arc::clone(&group) as Arc<_>,
        Arc::clone(&group) as Arc<_>,
        config.part_size,
    );

    let serve_clients = async {
        serve_http(&env, http_listener, router, shutdown).await?;
        // The other nodes still need this one while it finishes its copies and hands over.
        chunks.shutdown().await;
        metadata.hand_over().await;
        anyhow::Ok(())
    };
    let create_group = async {
        match metadata.create_group().await {
            Ok(()) => pending().await,
            Err(error) => error,
        }
    };
    tokio::select! {
        served = serve_clients => served?,
        served = &mut grpc => {
            served.context("cannot serve other nodes")?;
            return Err(anyhow!("the server for other nodes has stopped"));
        }
        error = create_group => return Err(error).context("cannot create the metadata group"),
        error = metadata.stopped() => return Err(error).context("the metadata has failed"),
        never = group.keep_checking_in(profile, &map, || store.counters()) => never,
    }

    let _ = stop_grpc.send(());
    match env.timeout(TIME_FOR_CALLS, grpc).await {
        Ok(served) => served.context("cannot serve other nodes")?,
        Err(_) => warn!("ending the calls of other nodes that still go on"),
    }
    metadata.shutdown().await;
    info!("stopped");
    Ok(())
}

/// Returns once every stream has finished or has run out of time.
async fn serve_http(
    env: &Env,
    listener: NodeListener,
    router: Router,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let (stopping, stopped) = oneshot::channel();
    let server = axum::serve(listener, router).with_graceful_shutdown(async move {
        shutdown.await;
        let _ = stopping.send(());
    });
    let out_of_time = async {
        let _ = stopped.await;
        env.clock.sleep(TIME_TO_FINISH).await;
    };
    tokio::select! {
        served = server => served,
        () = out_of_time => {
            warn!("cutting the streams that are still open");
            Ok(())
        }
    }
}
