//! Calls between nodes over gRPC. Each `Remote` client talks to one node, and [`serve`] answers
//! them. [`ClusterChunks`] spreads chunks over all nodes.

mod chunks;
mod cluster_chunks;
mod convert;
mod error;
mod known_map;
mod link;
mod metadata;
mod pieces;
mod raft;
mod server;

#[allow(
    clippy::allow_attributes_without_reason,
    reason = "generated from proto/reel.proto"
)]
mod proto {
    tonic::include_proto!("reel");
}

pub use chunks::RemoteChunks;
pub use cluster_chunks::ClusterChunks;
pub use error::{Malformed, RaftError, RpcError};
pub use known_map::KnownMap;
pub use link::InvalidAddress;
pub use metadata::{CheckIns, RemoteMetadata};
pub use raft::{Identity, Json, Raft, RaftReply, RemoteRaft};
pub use server::{Services, serve};
