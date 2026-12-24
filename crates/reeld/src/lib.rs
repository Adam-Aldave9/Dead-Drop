//! A Reel node, built from the roles it runs.

mod http;

use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{Context, bail};
use reel_env::Env;
use reel_meta::LocalMetadata;
use reel_storage::{ChunkStore, DataDir};
use tokio::sync::oneshot;
use tracing::{info, warn};

use http::HttpListener;

/// How long open streams may go on after a shutdown begins.
const TIME_TO_FINISH: Duration = Duration::from_secs(10);

pub struct Config {
    pub listen: SocketAddr,
    /// Must exist already.
    pub data_dir: PathBuf,
    /// The most bytes of chunks to keep.
    pub capacity: u64,
    /// The size of every part of an upload but the last.
    pub part_size: u32,
}

/// Runs a node until `shutdown` completes, or until it can no longer save metadata.
pub async fn run(
    env: Env,
    config: Config,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let data_dir = DataDir::open(env.clone(), config.data_dir.clone())
        .await
        .with_context(|| format!("cannot use {}", config.data_dir.display()))?;
    // The chunk store keeps the folder locked, for the metadata log as well.
    let chunks = ChunkStore::open(data_dir, config.capacity)
        .await
        .context("cannot open the chunk store")?;
    let metadata = LocalMetadata::open(env.clone(), config.data_dir)
        .await
        .context("cannot open the metadata log")?;
    let metadata = Arc::new(metadata);

    let listener = env
        .network
        .listen(config.listen)
        .await
        .with_context(|| format!("cannot listen on {}", config.listen))?;
    info!(address = %listener.local_addr()?, "listening");

    let router = reel_gateway::router(
        env.clone(),
        Arc::new(chunks),
        Arc::clone(&metadata) as Arc<_>,
        Arc::clone(&metadata) as Arc<_>,
        config.part_size,
    );
    let (stopping, stopped) = oneshot::channel();
    let server = axum::serve(HttpListener::new(env.clone(), listener), router)
        .with_graceful_shutdown(async move {
            shutdown.await;
            let _ = stopping.send(());
        });
    let out_of_time = async {
        let _ = stopped.await;
        env.clock.sleep(TIME_TO_FINISH).await;
    };
    tokio::select! {
        served = server => served?,
        () = out_of_time => warn!("cutting the streams that are still open"),
        () = metadata.failed() => bail!("the metadata log failed"),
    }
    info!("stopped");
    Ok(())
}
