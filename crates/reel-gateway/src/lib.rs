//! The HTTP API. It reaches chunks, metadata and the cluster only through their traits, so it
//! never needs to know how many nodes are behind them.

mod cluster;
mod error;
mod playback;
mod range;
mod uploads;
mod videos;

use std::sync::Arc;

use axum::{
    Router,
    routing::{get, post, put},
};
use reel_env::Env;
use reel_types::{Chunks, Cluster, Metadata};
use tokio::sync::Semaphore;

use error::ApiError;

/// More uploads than this wait for their turn.
const PARTS_IN_MEMORY: usize = 32;

#[derive(Clone)]
struct Gateway {
    env: Env,
    chunks: Arc<dyn Chunks>,
    metadata: Arc<dyn Metadata>,
    cluster: Arc<dyn Cluster>,
    part_size: u32,
    part_slots: Arc<Semaphore>,
}

/// Every part of an upload but the last must have exactly `part_size` bytes.
pub fn router(
    env: Env,
    chunks: Arc<dyn Chunks>,
    metadata: Arc<dyn Metadata>,
    cluster: Arc<dyn Cluster>,
    part_size: u32,
) -> Router {
    Router::new()
        .route("/v1/uploads", post(uploads::open))
        .route("/v1/uploads/{id}/parts/{n}", put(uploads::store_part))
        .route("/v1/uploads/{id}/commit", post(uploads::commit))
        .route("/v1/videos", get(videos::list))
        .route("/v1/videos/{id}", get(videos::show).delete(videos::delete))
        .route("/v1/videos/{id}/original", get(videos::original))
        .route("/v1/cluster", get(cluster::show))
        .fallback(async || ApiError::NoSuchAddress)
        .method_not_allowed_fallback(async || ApiError::WrongMethod)
        .with_state(Gateway {
            env,
            chunks,
            metadata,
            cluster,
            part_size,
            part_slots: Arc::new(Semaphore::new(PARTS_IN_MEMORY)),
        })
}
