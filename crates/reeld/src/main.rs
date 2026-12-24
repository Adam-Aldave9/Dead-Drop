use std::{
    collections::BTreeMap,
    env,
    io::{self, IsTerminal},
    net::SocketAddr,
    path::PathBuf,
};

use anyhow::{Context, bail};
use clap::Parser;
use reel_env::Env;
use reel_types::{MAX_CHUNK_SIZE, NodeId};
use reeld::Config;
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

/// openraft describes every election in about 20 long lines.
const LOG_LEVELS: &str = "info,openraft=warn";
const SNAPSHOT_EVERY: u64 = 5_000;

#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// This node's number, from the list of metadata nodes. It keeps the number for good.
    #[arg(long, env = "REEL_NODE_ID", value_name = "NUMBER")]
    node_id: u64,

    /// The number and gRPC address of each node, such as 1=reeld-1:9000,2=reeld-2:9000. The
    /// list must be the same on every node, and node 1 must be on it.
    #[arg(
        long,
        env = "REEL_METADATA_NODES",
        value_name = "NUMBER=HOST:PORT",
        value_delimiter = ',',
        required = true,
        value_parser = metadata_node
    )]
    metadata_nodes: Vec<(NodeId, String)>,

    /// Address to serve HTTP on. Reel has no user accounts, so keep it private.
    #[arg(long, env = "REEL_LISTEN", default_value = "127.0.0.1:8080")]
    listen: SocketAddr,

    /// Address to serve the other nodes on. They trust each other, so keep it private too.
    #[arg(long, env = "REEL_GRPC_LISTEN", default_value = "127.0.0.1:9000")]
    grpc_listen: SocketAddr,

    /// Folder for everything the node stores. It must exist, and only one node can use it.
    #[arg(long, env = "REEL_DATA_DIR")]
    data_dir: PathBuf,

    /// The most bytes of video to keep. Set it below the size of the disk, because the
    /// node cannot check that, and metadata needs room too.
    #[arg(long, env = "REEL_CAPACITY", value_name = "BYTES")]
    capacity: u64,
}

fn metadata_node(text: &str) -> Result<(NodeId, String), String> {
    let wrong = || format!("{text:?} must look like 1=reeld-1:9000");
    let (number, address) = text.split_once('=').ok_or_else(wrong)?;
    let number = number.trim().parse().map_err(|_| wrong())?;
    Ok((NodeId::new(number), address.trim().to_owned()))
}

/// Two nodes with the same number or address could never form a group.
fn all_different(listed: Vec<(NodeId, String)>) -> anyhow::Result<BTreeMap<NodeId, String>> {
    let mut nodes = BTreeMap::new();
    for (node_id, address) in listed {
        if nodes.values().any(|other| *other == address) {
            bail!("two metadata nodes have the address {address}");
        }
        if nodes.insert(node_id, address).is_some() {
            bail!("two metadata nodes have the number {node_id}");
        }
    }
    Ok(nodes)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    start_logging();

    let shutdown = shutdown_signal().context("cannot listen for shutdown signals")?;
    let config = Config {
        node_id: NodeId::new(args.node_id),
        metadata_nodes: all_different(args.metadata_nodes)?,
        listen: args.listen,
        grpc_listen: args.grpc_listen,
        data_dir: args.data_dir,
        capacity: args.capacity,
        part_size: MAX_CHUNK_SIZE,
        snapshot_every: SNAPSHOT_EVERY,
    };
    reeld::run(Env::real(), config, shutdown).await
}

/// `RUST_LOG` comes last, so it can change the usual levels one by one.
fn start_logging() {
    let chosen = env::var(EnvFilter::DEFAULT_ENV).unwrap_or_default();
    let filter = EnvFilter::builder().parse_lossy(format!("{LOG_LEVELS},{chosen}"));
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
