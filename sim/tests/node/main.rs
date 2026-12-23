//! A whole node in the simulator: its HTTP API, how it stops and comes back, `reel put`,
//! and crashes at random moments.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

mod api;
mod client;
mod crashes;
mod lifecycle;
mod put;
mod watched;

use std::{
    future::pending,
    io::ErrorKind,
    net::Ipv4Addr,
    path::{Path, PathBuf},
};

use reel_env::{Env, sim::SimDisk};
use reel_types::ChunkId;
use reeld::Config;
use turmoil::Sim;

const DATA_DIR: &str = "/data";
const NO_LIMIT: u64 = u64::MAX;
const PART: u32 = 1_000;
/// For videos that do not fit into the buffers between the node and its client.
const LARGE_PART: u32 = 100_000;
const LARGE_VIDEO: usize = 6_000_000;

fn config(capacity: u64, part_size: u32) -> Config {
    Config {
        listen: (Ipv4Addr::UNSPECIFIED, 8080).into(),
        data_dir: DATA_DIR.into(),
        capacity,
        part_size,
    }
}

fn create_data_dir(env: &Env) {
    match env.disk.create_dir(Path::new(DATA_DIR)) {
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        created => created.unwrap(),
    }
    env.disk.sync_dir(Path::new("/")).unwrap();
}

fn start_node(sim: &mut Sim<'_>, disk: SimDisk, capacity: u64, part_size: u32) {
    start_node_in(sim, Env::simulated(1, disk), capacity, part_size);
}

fn start_node_in(sim: &mut Sim<'_>, env: Env, capacity: u64, part_size: u32) {
    sim.host("node", move || {
        let env = env.clone();
        async move {
            create_data_dir(&env);
            Ok(reeld::run(env, config(capacity, part_size), pending()).await?)
        }
    });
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
