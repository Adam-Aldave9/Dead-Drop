//! A node, built from the roles it runs.

mod analytics;
mod events;
mod listener;
mod role;
mod worker;

use std::{
    collections::BTreeMap, io, net::SocketAddr, path::PathBuf, pin::pin, sync::Arc, time::Duration,
};

use anyhow::{Context, anyhow};
use axum::Router;
use futures_util::future;
use tokio::sync::{oneshot, watch};
use tracing::{info, warn};
pub use video_analytics::Thresholds;
use video_env::Env;
use video_gateway::{Sizes, WebPage};
pub use video_meta::{InvalidLimits, SilenceLimits};
use video_rpc::{ClusterChunks, KnownMap, RemoteAnalytics};
pub use video_storage::Deletion;
use video_types::{FailureDomain, GarbageLimits, NodeId};

pub use analytics::{AnalyticsConfig, count_events};
use events::Events;
use listener::NodeListener;
use role::Role;
pub use worker::{WorkerConfig, work};

/// How long open streams may go on after a shutdown begins.
const TIME_TO_FINISH: Duration = Duration::from_secs(10);
/// How long the calls of other nodes may go on after that.
const TIME_FOR_CALLS: Duration = Duration::from_secs(3);

/// A node always serves HTTP. The rest of its roles follow from this. Only a worker and an analytics
/// node are different: see [`WorkerConfig`] and [`AnalyticsConfig`].
pub struct Config {
    /// The gRPC address of each node that keeps metadata. Every node needs the same list.
    pub metadata_nodes: BTreeMap<NodeId, String>,
    /// Where to serve HTTP for everyone who has a link.
    pub listen: SocketAddr,
    /// Where to serve it for whoever runs the nodes, with all videos and the cluster. It has no
    /// password, so only they may reach it.
    pub admin_listen: SocketAddr,
    /// `None` for a node that is only a gateway.
    pub storage: Option<StorageConfig>,
    /// The folder with the built web page. Without it, the node serves only the API.
    pub web_dir: Option<PathBuf>,
    /// The hosts and ports of Kafka, with commas between them. Without it, nobody hears what
    /// happens in the cluster. All else works just the same.
    pub kafka: Option<String>,
    /// Where the analytics node answers. Without it, nobody can see how many watch.
    pub analytics: Option<String>,
    /// The size of every part of an upload but the last.
    pub part_size: u32,
    /// Files with more bytes are refused.
    pub largest_file: u64,
}

/// For a node that stores chunks. If it is on the list of metadata nodes, it keeps metadata too.
pub struct StorageConfig {
    pub node_id: NodeId,
    /// Where the other nodes reach this one. The list has the address of a metadata node.
    pub address: Option<String>,
    /// What can fail together with this node, such as its machine. By default the node stands
    /// alone.
    pub failure_domain: Option<FailureDomain>,
    /// Where to serve the other nodes.
    pub grpc_listen: SocketAddr,
    /// Must exist already.
    pub data_dir: PathBuf,
    /// The most bytes of chunks to keep.
    pub capacity: u64,
    /// How many changes to the metadata go by between two snapshots.
    pub snapshot_every: u64,
    pub silence: SilenceLimits,
    /// What happens to chunks that the node no longer needs.
    pub deletion: Deletion,
    /// The same on every node.
    pub garbage: GarbageLimits,
}

/// Runs a node until `shutdown` completes, or until it can no longer save metadata.
pub async fn run(
    env: Env,
    config: Config,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let web_page = match config.web_dir {
        Some(folder) => {
            let shown = folder.display().to_string();
            let loading = WebPage::load(&env, folder).await;
            loading.with_context(|| format!("cannot use the web page in {shown}"))?
        }
        None => WebPage::default(),
    };
    let analytics = config
        .analytics
        .map(|address| RemoteAnalytics::new(env.clone(), &address));
    let analytics = analytics.transpose()?;
    let grpc_listen = config.storage.as_ref().map(|storage| storage.grpc_listen);
    let map = Arc::new(KnownMap::new(env.clone()));
    let chunks = Arc::new(ClusterChunks::new(env.clone(), Arc::clone(&map)));
    let role = Role::open(&env, config.storage, config.metadata_nodes, &map).await?;

    let grpc_listener = match grpc_listen {
        Some(address) => {
            let listener = NodeListener::bind(&env, address).await?;
            info!(address = %listener.address()?, "listening for other nodes");
            Some(listener)
        }
        None => None,
    };
    let admin_listener = NodeListener::bind(&env, config.admin_listen).await?;
    info!(address = %admin_listener.address()?, "listening for the admin");
    let http_listener = NodeListener::bind(&env, config.listen).await?;
    info!(address = %http_listener.address()?, "listening");

    let (stop_grpc, grpc_stopped) = oneshot::channel::<()>();
    let services = role.services(&map);
    let mut grpc = pin!(async {
        let stopped = async {
            let _ = grpc_stopped.await;
        };
        match grpc_listener.zip(services) {
            Some((listener, services)) => {
                video_rpc::serve(listener.connections(), services, stopped).await
            }
            None => {
                stopped.await;
                Ok(())
            }
        }
    });
    let events = Events::connect(&env, config.kafka);
    let (metadata, cluster) = role.metadata();
    let routers = video_gateway::routers(
        env.clone(),
        video_gateway::Services {
            chunks: Arc::clone(&chunks) as Arc<_>,
            metadata,
            cluster,
            map: Arc::clone(&map),
            events: events.log(),
            analytics: analytics.map(|analytics| Arc::new(analytics) as Arc<_>),
        },
        web_page,
        Sizes {
            part: config.part_size,
            largest_file: config.largest_file,
        },
    );

    let serve_clients = async {
        let ports = [
            (http_listener, routers.public),
            (admin_listener, routers.admin),
        ];
        serve_http(&env, ports, shutdown).await?;
        // The other nodes still need this one while it finishes its copies and hands over.
        chunks.shutdown().await;
        role.hand_over().await;
        anyhow::Ok(())
    };
    tokio::select! {
        served = serve_clients => served?,
        served = &mut grpc => {
            served.context("cannot serve other nodes")?;
            return Err(anyhow!("the server for other nodes has stopped"));
        }
        error = role.work(&env, &map, &chunks, events.log()) => return Err(error),
        never = events.work() => match never {},
    }

    let _ = stop_grpc.send(());
    match env.timeout(TIME_FOR_CALLS, grpc).await {
        Ok(served) => served.context("cannot serve other nodes")?,
        Err(_) => warn!("ending the calls of other nodes that still go on"),
    }
    role.shutdown().await;
    events.shutdown().await;
    info!("stopped");
    Ok(())
}

/// Returns once every stream on both ports has finished or has run out of time.
async fn serve_http(
    env: &Env,
    ports: [(NodeListener, Router); 2],
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    let (stop, stopping) = watch::channel(false);
    let [public, admin] = ports.map(|(listener, router)| {
        let mut stopping = stopping.clone();
        let server = axum::serve(listener, router).with_graceful_shutdown(async move {
            let _ = stopping.wait_for(|stop| *stop).await;
        });
        server.into_future()
    });
    let out_of_time = async {
        shutdown.await;
        stop.send_replace(true);
        env.clock.sleep(TIME_TO_FINISH).await;
    };
    tokio::select! {
        served = future::try_join(public, admin) => served.map(|_| ()),
        () = out_of_time => {
            warn!("cutting the streams that are still open");
            Ok(())
        }
    }
}
