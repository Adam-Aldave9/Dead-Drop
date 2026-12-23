use std::{
    io::{self, IsTerminal},
    net::SocketAddr,
    path::PathBuf,
};

use anyhow::Context;
use clap::Parser;
use reel_env::Env;
use reel_types::MAX_CHUNK_SIZE;
use reeld::Config;
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::{EnvFilter, filter::LevelFilter};

#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// Address to serve HTTP on. Reel has no user accounts, so keep it private.
    #[arg(long, env = "REEL_LISTEN", default_value = "127.0.0.1:8080")]
    listen: SocketAddr,

    /// Folder for everything the node stores. It must exist, and only one node can use it.
    #[arg(long, env = "REEL_DATA_DIR")]
    data_dir: PathBuf,

    /// The most bytes of video to keep. Set it below the size of the disk, because the
    /// node cannot check that, and metadata needs room too.
    #[arg(long, env = "REEL_CAPACITY", value_name = "BYTES")]
    capacity: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    start_logging();

    let shutdown = shutdown_signal().context("cannot listen for shutdown signals")?;
    let config = Config {
        listen: args.listen,
        data_dir: args.data_dir,
        capacity: args.capacity,
        part_size: MAX_CHUNK_SIZE,
    };
    reeld::run(Env::real(), config, shutdown).await
}

fn start_logging() {
    let filter = EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .from_env_lossy();
    tracing_subscriber::fmt()
        .with_ansi(io::stdout().is_terminal())
        .with_env_filter(filter)
        .init();
}

fn shutdown_signal() -> io::Result<impl Future<Output = ()>> {
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
}
