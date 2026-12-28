use std::{
    collections::BTreeMap,
    env,
    io::{self, IsTerminal},
    net::SocketAddr,
    num::{NonZeroU32, NonZeroUsize},
    path::PathBuf,
    thread,
    time::Duration,
};

use anyhow::{Context, bail};
use clap::{Parser, ValueEnum, builder::NonEmptyStringValueParser};
use tokio::signal::unix::{SignalKind, signal};
use tracing::warn;
use tracing_subscriber::EnvFilter;
use video_env::Env;
use video_node::{
    AnalyticsConfig, Config, Deletion, SilenceLimits, StorageConfig, Thresholds, WorkerConfig,
};
use video_types::{FailureDomain, GarbageLimits, MAX_CHUNK_SIZE, MAX_CHUNKS, NodeId};

/// openraft describes every election in about 20 long lines.
const LOG_LEVELS: &str = "info,openraft=warn";
const SNAPSHOT_EVERY: u64 = 5_000;
/// FFmpeg gets this many threads for each job.
const CPUS_PER_JOB: usize = 2;

#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// This node's number, which it keeps for good. If it is on the list of metadata nodes, the
    /// node keeps metadata as well as chunks. A node without a number stores nothing and is only a
    /// gateway.
    #[arg(
        long,
        env = "VIDEO_NODE_ID",
        value_name = "NUMBER",
        requires = "data_dir",
        requires = "capacity"
    )]
    node_id: Option<u64>,

    /// Only do jobs, such as encoding videos. A worker has no number, stores nothing and serves
    /// nobody. Apart from this it needs only the list of metadata nodes, a data folder of its own
    /// for the files of its jobs, and FFmpeg.
    #[arg(long, env = "VIDEO_WORKER")]
    worker: bool,

    /// Only count who watches what, and propose which videos are hot. One such node is enough for a
    /// cluster. It has no number and stores no video. Apart from this it needs the list of metadata
    /// nodes, Kafka, and a data folder of its own for the counts.
    #[arg(long, env = "VIDEO_COUNT_EVENTS")]
    count_events: bool,

    /// The number and gRPC address of each node that keeps metadata, such as
    /// 1=node-1:9000,2=node-2:9000. The list must be the same on every node, and node 1 must be
    /// on it.
    #[arg(
        long,
        env = "VIDEO_METADATA_NODES",
        value_name = "NUMBER=HOST:PORT",
        value_delimiter = ',',
        required = true,
        value_parser = metadata_node
    )]
    metadata_nodes: Vec<(NodeId, String)>,

    /// Where the other nodes reach this one, such as node-4:9000. A node on the list of metadata
    /// nodes does not need it.
    #[arg(
        long,
        env = "VIDEO_ADDRESS",
        value_name = "HOST:PORT",
        requires = "node_id"
    )]
    address: Option<String>,

    /// What can fail together with this node, such as the name of its machine. Copies of a chunk go
    /// to different ones if there are enough. By default the node counts as a machine of its own.
    #[arg(
        long,
        env = "VIDEO_FAILURE_DOMAIN",
        value_name = "NAME",
        requires = "node_id",
        value_parser = NonEmptyStringValueParser::new()
    )]
    failure_domain: Option<String>,

    /// Folder with the built web page, which the node then serves beside its API.
    #[arg(long, env = "VIDEO_WEB_DIR")]
    web_dir: Option<PathBuf>,

    /// Where Kafka runs, such as kafka:9092. The node then reports there what is watched. It starts
    /// and works without Kafka too.
    #[arg(
        long,
        env = "VIDEO_KAFKA",
        value_name = "HOST:PORT",
        value_parser = NonEmptyStringValueParser::new()
    )]
    kafka: Option<String>,

    /// Where the node with --count-events answers, such as analytics:9000. The web page then shows
    /// how many watch, and what they watch most.
    #[arg(long, env = "VIDEO_ANALYTICS", value_name = "HOST:PORT")]
    analytics: Option<String>,

    /// Address to serve HTTP on. Anyone who reaches it can upload, so keep it private.
    #[arg(long, env = "VIDEO_LISTEN", default_value = "127.0.0.1:8080")]
    listen: SocketAddr,

    /// Address of the admin page. It lists and deletes every video and has no password, so nobody
    /// but you may reach it.
    #[arg(long, env = "VIDEO_ADMIN_LISTEN", default_value = "127.0.0.1:8090")]
    admin_listen: SocketAddr,

    /// The most bytes that an uploaded file can have. At most 64 GiB are possible.
    #[arg(
        long,
        env = "VIDEO_MAX_FILE_SIZE",
        value_name = "BYTES",
        default_value_t = u64::from(MAX_CHUNK_SIZE) * MAX_CHUNKS as u64
    )]
    max_file_size: u64,

    /// Address to serve the other nodes on. They trust each other, so keep it private too.
    #[arg(long, env = "VIDEO_GRPC_LISTEN", default_value = "127.0.0.1:9000")]
    grpc_listen: SocketAddr,

    /// Folder for everything the node stores. It must exist, and only one node can use it.
    #[arg(long, env = "VIDEO_DATA_DIR")]
    data_dir: Option<PathBuf>,

    /// The most bytes of video to keep. Set it below the size of the disk, because the
    /// node cannot check that, and metadata needs room too.
    #[arg(
        long,
        env = "VIDEO_CAPACITY",
        value_name = "BYTES",
        requires = "node_id"
    )]
    capacity: Option<u64>,

    /// Gateways try a node last once it has been silent for this long. It must be the same on
    /// every metadata node.
    #[arg(
        long,
        env = "VIDEO_SUSPECT_AFTER",
        value_name = "SECONDS",
        default_value_t = 5
    )]
    suspect_after: u64,

    /// A node that has been silent for this long is marked Down, and its chunks belong to other
    /// nodes until it returns. It must be the same on every metadata node.
    #[arg(
        long,
        env = "VIDEO_DOWN_AFTER",
        value_name = "SECONDS",
        default_value_t = 600
    )]
    down_after: u64,

    /// What to do with the chunks that this node no longer needs.
    #[arg(long, env = "VIDEO_DELETION", value_enum, default_value_t)]
    deletion: DeletionMode,

    /// Divides the 1, 12 and 24 hours that protect the chunks of an upload from deletion, so that a
    /// test need not wait for a day. It must be the same on every node. Use it only if all of them
    /// have the same clock, or the chunks of a new video could be deleted.
    #[arg(
        long,
        env = "VIDEO_DIVIDE_GARBAGE_LIMITS",
        value_name = "NUMBER",
        default_value_t = NonZeroU32::MIN
    )]
    divide_garbage_limits: NonZeroU32,

    #[command(flatten)]
    thresholds: ThresholdArgs,
}

/// Only a node with --count-events uses these. A window is 10 seconds long.
#[derive(clap::Args)]
struct ThresholdArgs {
    /// So many viewers make a video hot. It then gets five copies.
    #[arg(
        long,
        env = "VIDEO_HOT_VIEWERS",
        value_name = "NUMBER",
        default_value_t = Thresholds::default().hot
    )]
    hot_viewers: u32,

    /// The number of viewers is the average of so many windows.
    #[arg(
        long,
        env = "VIDEO_HOT_WINDOWS",
        value_name = "NUMBER",
        default_value_t = Thresholds::default().averaged
    )]
    hot_windows: u32,

    /// With fewer viewers than this, a hot video starts to cool.
    #[arg(
        long,
        env = "VIDEO_QUIET_VIEWERS",
        value_name = "NUMBER",
        default_value_t = Thresholds::default().quiet
    )]
    quiet_viewers: u32,

    /// After so many windows in a row with so few viewers, a video is no longer hot.
    #[arg(
        long,
        env = "VIDEO_QUIET_WINDOWS",
        value_name = "NUMBER",
        default_value_t = Thresholds::default().cool_after
    )]
    quiet_windows: u32,
}

impl From<ThresholdArgs> for Thresholds {
    fn from(args: ThresholdArgs) -> Self {
        Self {
            hot: args.hot_viewers,
            averaged: args.hot_windows,
            quiet: args.quiet_viewers,
            cool_after: args.quiet_windows,
        }
    }
}

#[derive(Clone, Copy, Default, ValueEnum)]
enum DeletionMode {
    /// Keep them.
    Off,
    /// Keep them, and log which ones could go.
    Report,
    /// Delete them once nothing can need them any more.
    #[default]
    Delete,
}

impl From<DeletionMode> for Deletion {
    fn from(mode: DeletionMode) -> Self {
        match mode {
            DeletionMode::Off => Self::Off,
            DeletionMode::Report => Self::Report,
            DeletionMode::Delete => Self::Delete,
        }
    }
}

fn metadata_node(text: &str) -> Result<(NodeId, String), String> {
    let wrong = || format!("{text:?} must look like 1=node-1:9000");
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
    let metadata_nodes = all_different(args.metadata_nodes)?;
    if args.count_events {
        if args.worker || args.node_id.is_some() {
            bail!("a node that counts events does nothing else, so it has no number and no jobs");
        }
        let config = AnalyticsConfig {
            metadata_nodes,
            kafka: args
                .kafka
                .context("a node that counts events needs Kafka")?,
            grpc_listen: args.grpc_listen,
            folder: (args.data_dir).context("a node that counts events needs a data folder")?,
            thresholds: args.thresholds.into(),
        };
        return video_node::count_events(Env::real(), config, shutdown).await;
    }
    if args.worker {
        if args.node_id.is_some() {
            bail!("a worker has no number, because it runs beside a node and not as a part of it");
        }
        let folder = args.data_dir;
        let config = WorkerConfig {
            metadata_nodes,
            folder: folder.context("a worker needs a data folder for the files of its jobs")?,
            jobs_at_once: jobs_at_once().context("cannot count the CPUs")?,
        };
        return video_node::work(Env::real(), config, shutdown).await;
    }
    let [suspect_after, down_after] =
        [args.suspect_after, args.down_after].map(Duration::from_secs);
    let silence = SilenceLimits::new(suspect_after, down_after)?;
    let garbage = GarbageLimits::default().divided_by(args.divide_garbage_limits)?;
    if garbage != GarbageLimits::default() {
        let kept = garbage.unused();
        warn!(
            ?kept,
            "unused chunks go sooner than usual, so all clocks must agree"
        );
    }
    // clap has made sure that a node with a number has the other two as well.
    let storage = args.node_id.zip(args.data_dir).zip(args.capacity);
    let storage = storage.map(|((node_id, data_dir), capacity)| StorageConfig {
        node_id: NodeId::new(node_id),
        address: args.address,
        failure_domain: args.failure_domain.map(FailureDomain::new),
        grpc_listen: args.grpc_listen,
        data_dir,
        capacity,
        snapshot_every: SNAPSHOT_EVERY,
        silence,
        deletion: args.deletion.into(),
        garbage,
    });
    let config = Config {
        metadata_nodes,
        listen: args.listen,
        admin_listen: args.admin_listen,
        storage,
        web_dir: args.web_dir,
        kafka: args.kafka,
        analytics: args.analytics,
        part_size: MAX_CHUNK_SIZE,
        largest_file: args.max_file_size,
    };
    video_node::run(Env::real(), config, shutdown).await
}

/// In a container, its CPU limit counts.
fn jobs_at_once() -> io::Result<NonZeroUsize> {
    let cpus = thread::available_parallelism()?;
    Ok(NonZeroUsize::new(cpus.get() / CPUS_PER_JOB).unwrap_or(NonZeroUsize::MIN))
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
