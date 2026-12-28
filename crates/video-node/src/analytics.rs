use std::{
    collections::BTreeMap,
    io::ErrorKind,
    net::SocketAddr,
    path::{Path, PathBuf},
    pin::pin,
    sync::Arc,
};

use anyhow::{Context, anyhow};
use tokio::sync::oneshot;
use tracing::{info, warn};
use video_analytics::{AnalyticsNode, Thresholds};
use video_env::{Env, Lock};
use video_events::KafkaLog;
use video_meta::RemoteGroup;
use video_rpc::KnownMap;
use video_types::NodeId;

use crate::{TIME_FOR_CALLS, listener::NodeListener};

/// For a process that only counts what the events say. It has no number and stores no chunks.
pub struct AnalyticsConfig {
    /// The same list as on every node.
    pub metadata_nodes: BTreeMap<NodeId, String>,
    /// The hosts and ports of Kafka, with commas between them.
    pub kafka: String,
    /// Where to answer gateways.
    pub grpc_listen: SocketAddr,
    /// Where to keep the counts. It must exist already.
    pub folder: PathBuf,
    pub thresholds: Thresholds,
}

/// Counts until `shutdown` completes.
pub async fn count_events(
    env: Env,
    config: AnalyticsConfig,
    shutdown: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    let thresholds = config.thresholds.check()?;
    let shown = config.folder.display().to_string();
    let lock = lock(&env, &config.folder).await;
    let _lock = lock.with_context(|| format!("cannot keep the counts in {shown}"))?;
    let map = Arc::new(KnownMap::new(env.clone()));
    let group = RemoteGroup::new(env.clone(), &config.metadata_nodes, Arc::clone(&map))?;
    let group = Arc::new(group);
    let log = KafkaLog::new(env.clone(), &config.kafka);
    let log = Arc::new(log.with_context(|| format!("cannot use Kafka at {}", config.kafka))?);
    let listener = NodeListener::bind(&env, config.grpc_listen).await?;
    info!(address = %listener.address()?, "listening for gateways");
    let node = Arc::new(AnalyticsNode::new(
        env.clone(),
        Arc::clone(&log) as Arc<_>,
        Arc::clone(&group) as Arc<_>,
        map,
        config.folder,
        thresholds,
    ));

    {
        let (stop, stopped) = oneshot::channel::<()>();
        let stopped = async {
            let _ = stopped.await;
        };
        let answers = Arc::clone(&node) as Arc<_>;
        let serving = video_rpc::serve_analytics(listener.connections(), answers, stopped);
        let mut serving = pin!(serving);
        tokio::select! {
            served = &mut serving => {
                served.context("cannot answer gateways")?;
                return Err(anyhow!("the server for gateways has stopped"));
            }
            () = node.run(shutdown) => {}
            never = group.keep_asking_for_news() => never,
            never = log.keep_topics() => match never {},
        }
        let _ = stop.send(());
        match env.timeout(TIME_FOR_CALLS, serving).await {
            Ok(served) => served.context("cannot answer gateways")?,
            Err(_) => warn!("ending the calls of gateways that still go on"),
        }
    }
    // This closes its file. It only fails if the runtime ends first.
    let _ = env.blocking(move || drop(node)).await;
    log.close().await;
    info!("stopped");
    Ok(())
}

async fn lock(env: &Env, folder: &Path) -> anyhow::Result<Lock> {
    let (disk, path) = (env.disk.clone(), folder.join("analytics.lock"));
    let locked = env.blocking(move || disk.lock(&path)).await?;
    locked.map_err(|error| match error.kind() {
        ErrorKind::WouldBlock => anyhow!("another analytics node is using the folder"),
        _ => error.into(),
    })
}
