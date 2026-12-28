//! Three whole nodes in the simulator: their HTTP API, how they stop and come back, `video put`,
//! crashes at random moments, and videos that play while one node after another is lost.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

mod api;
mod client;
mod clock;
mod crashes;
mod disk_check;
mod five;
mod lifecycle;
mod losses;
mod put;
mod watched;

use std::{
    future::pending,
    io::ErrorKind,
    net::Ipv4Addr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use tracing::subscriber::{NoSubscriber, with_default};
use turmoil::Sim;
use video_env::{
    Env,
    sim::{Fault, SimDisk},
};
use video_node::{Config, Deletion, SilenceLimits, StorageConfig};
use video_sim::CrashKind;
use video_types::{ChunkId, GarbageLimits, NodeId};

use clock::SettableClock;

const NODES: [&str; 3] = ["node-1", "node-2", "node-3"];
/// The node that clients use if a test does not choose another.
const GATEWAY: &str = NODES[0];
const PORT: u16 = 8080;
const ADMIN_PORT: u16 = 8090;
const DATA_DIR: &str = "/data";
const NO_LIMIT: u64 = u64::MAX;
const PART: u32 = 1_000;
/// For videos that do not fit into the buffers between the node and its client.
const LARGE_PART: u32 = 100_000;
const LARGE_VIDEO: usize = 6_000_000;
const SNAPSHOT_EVERY: u64 = 20;
const LONGEST_DELAY: Duration = Duration::from_millis(20);
const TEN_MINUTES: Duration = Duration::from_secs(600);

fn builder(seed: u64) -> turmoil::Builder {
    let mut builder = video_sim::builder(seed);
    builder
        .max_message_latency(LONGEST_DELAY)
        .simulation_duration(TEN_MINUTES);
    builder
}

/// `node` counts from zero.
fn config(node: usize, capacity: u64, part_size: u32) -> Config {
    let numbered = (1..).map(NodeId::new).zip(NODES);
    Config {
        metadata_nodes: numbered
            .map(|(id, host)| (id, format!("{host}:9000")))
            .collect(),
        listen: (Ipv4Addr::UNSPECIFIED, PORT).into(),
        admin_listen: (Ipv4Addr::UNSPECIFIED, ADMIN_PORT).into(),
        storage: Some(StorageConfig {
            node_id: NodeId::new(node as u64 + 1),
            address: None,
            failure_domain: None,
            grpc_listen: (Ipv4Addr::UNSPECIFIED, 9000).into(),
            data_dir: DATA_DIR.into(),
            capacity,
            snapshot_every: SNAPSHOT_EVERY,
            silence: SilenceLimits::default(),
            deletion: Deletion::Off,
            garbage: GarbageLimits::default(),
        }),
        web_dir: None,
        kafka: None,
        analytics: None,
        part_size,
        largest_file: u64::MAX,
    }
}

fn create_data_dir(env: &Env) {
    match env.disk.create_dir(Path::new(DATA_DIR)) {
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        created => created.unwrap(),
    }
    env.disk.sync_dir(Path::new("/")).unwrap();
}

/// What a test can do to the machine that a node runs on.
#[derive(Clone)]
struct Machine {
    env: Env,
    disk: SimDisk,
    clock: Arc<SettableClock>,
}

impl Machine {
    fn new(seed: u64) -> Self {
        let disk = SimDisk::new();
        let mut env = Env::simulated(seed, disk.clone());
        let clock = SettableClock::install(&mut env);
        Self { env, disk, clock }
    }
}

fn machines() -> [Machine; 3] {
    [101, 102, 103].map(Machine::new)
}

/// Fails the simulation if a node ends.
fn start_nodes(sim: &mut Sim<'_>, capacity: u64, part_size: u32) -> [Machine; 3] {
    let machines = machines();
    for (node, machine) in machines.iter().enumerate() {
        let env = machine.env.clone();
        sim.host(NODES[node], move || {
            let env = env.clone();
            async move {
                create_data_dir(&env);
                Ok(video_node::run(env, config(node, capacity, part_size), pending()).await?)
            }
        });
    }
    machines
}

/// Ends a node, which then starts again at once.
///
/// tokio drops the open connections of a dead node in an order that no seed controls. The other
/// nodes hear nothing of it until they send something. A client hears of all of them at once, so
/// it makes no difference to it. After that, messages to it take up to `delay` again.
fn crash(
    sim: &mut Sim<'_>,
    host: &str,
    disk: &SimDisk,
    kind: CrashKind,
    clients: &[&str],
    delay: Duration,
) {
    // redb would otherwise save its state while the node is dropped.
    disk.break_after(0, Fault::Stop);
    let others = NODES.into_iter().filter(|other| *other != host);
    for other in others.clone() {
        sim.partition(host, other);
    }
    for client in clients {
        sim.set_link_latency(*client, host, Duration::ZERO);
    }
    with_default(NoSubscriber::default(), || {
        if kind == CrashKind::PowerCut {
            sim.crash(host);
        }
        sim.bounce(host);
    });
    for client in clients {
        sim.set_link_max_message_latency(*client, host, delay);
    }
    for other in others {
        sim.repair(host, other);
    }
    disk.repair();
}

fn chunk_path(id: ChunkId) -> PathBuf {
    let name = id.to_string();
    Path::new(DATA_DIR)
        .join("chunks")
        .join(&name[..2])
        .join(name)
}

/// Bytes that make every part different.
fn file(size: usize) -> Vec<u8> {
    (0..size as u32)
        .map(|n| (n % 251) as u8 ^ (n / 251) as u8)
        .collect()
}
