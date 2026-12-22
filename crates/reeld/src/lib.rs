//! A Reel node, built from the roles it runs.

mod http;

use std::net::SocketAddr;

use anyhow::Context;
use reel_env::Env;
use tracing::info;

use http::HttpListener;

pub struct Config {
    pub listen: SocketAddr,
}

/// Runs a node until `shutdown` completes and its open requests have finished.
pub async fn run(
    env: Env,
    config: Config,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let listener = env
        .network
        .listen(config.listen)
        .await
        .with_context(|| format!("cannot listen on {}", config.listen))?;
    info!(address = %listener.local_addr()?, "listening");

    axum::serve(HttpListener::new(env, listener), reel_gateway::router())
        .with_graceful_shutdown(shutdown)
        .await?;
    info!("stopped");
    Ok(())
}
