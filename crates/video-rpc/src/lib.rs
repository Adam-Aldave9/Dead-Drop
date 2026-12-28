//! Calls between nodes over gRPC. Each `Remote` client talks to one node, and [`serve`] answers
//! them. [`ClusterChunks`] spreads chunks over all nodes, and [`RangeReader`] reads videos from it.

mod analytics;
mod chunks;
mod cluster_chunks;
mod confirm;
mod convert;
mod error;
mod jobs;
mod known_map;
mod link;
mod metadata;
mod pace;
mod pieces;
mod raft;
mod range_reader;
mod read;
mod server;
mod write;

#[allow(
    clippy::allow_attributes_without_reason,
    reason = "generated from proto/video.proto"
)]
mod proto {
    tonic::include_proto!("video");
}

pub use analytics::RemoteAnalytics;
pub use chunks::RemoteChunks;
pub use cluster_chunks::{ClusterChunks, HomeCopies};
pub use error::{Malformed, RaftError, RpcError};
pub use known_map::KnownMap;
pub use link::InvalidAddress;
pub use metadata::{AsOf, CheckIns, RemoteMetadata};
pub use raft::{Identity, Json, Raft, RaftReply, RemoteRaft};
pub use range_reader::RangeReader;
pub use server::{MetadataServices, Services, serve, serve_analytics};
