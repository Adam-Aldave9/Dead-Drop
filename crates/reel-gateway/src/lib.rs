//! The HTTP API and the web page. They reach chunks, metadata and the cluster only through their
//! traits, so they never need to know how many nodes are behind them.

mod cluster;
mod error;
mod hls;
mod playback;
mod playlists;
mod range;
mod readiness;
mod reports;
mod uploads;
mod videos;
mod web_page;

use std::{sync::Arc, time::Duration};

use axum::{
    Router,
    extract::DefaultBodyLimit,
    routing::{get, post, put},
};
use reel_env::Env;
use reel_rpc::KnownMap;
use reel_types::{Chunks, Cluster, Metadata};
use tokio::sync::Semaphore;

use error::ApiError;
pub use web_page::{WebPage, WebPageError};

/// More uploads than this wait for their turn.
const PARTS_IN_MEMORY: usize = 32;
const BODY_TIME: Duration = Duration::from_secs(60);
/// For caches, if an address always stands for the same bytes.
const FOR_GOOD: &str = "public, max-age=31536000, immutable";

#[derive(Clone)]
struct Gateway {
    env: Env,
    chunks: Arc<dyn Chunks>,
    metadata: Arc<dyn Metadata>,
    cluster: Arc<dyn Cluster>,
    map: Arc<KnownMap>,
    web_page: Arc<WebPage>,
    part_size: u32,
    part_slots: Arc<Semaphore>,
}

/// Every part of an upload but the last must have exactly `part_size` bytes.
pub fn router(
    env: Env,
    chunks: Arc<dyn Chunks>,
    metadata: Arc<dyn Metadata>,
    cluster: Arc<dyn Cluster>,
    map: Arc<KnownMap>,
    web_page: WebPage,
    part_size: u32,
) -> Router {
    Router::new()
        .route("/v1/uploads", post(uploads::open))
        .route("/v1/uploads/{id}/parts/{n}", put(uploads::store_part))
        .route("/v1/uploads/{id}/commit", post(uploads::commit))
        .route("/v1/videos", get(videos::list))
        .route("/v1/videos/{id}", get(videos::show).delete(videos::delete))
        .route("/v1/videos/{id}/original", get(videos::original))
        .route("/v1/videos/{id}/process", post(videos::process))
        .route("/v1/videos/{id}/master.m3u8", get(hls::master))
        .route("/v1/videos/{id}/hls/{version}/{track}", get(hls::track))
        .route(
            "/v1/videos/{id}/hls/{version}/{track}/{file}",
            get(hls::file),
        )
        .route(
            "/v1/videos/{id}/events",
            post(reports::check).layer(DefaultBodyLimit::max(reports::MOST_BYTES)),
        )
        .route("/v1/cluster", get(cluster::show))
        .route("/readyz", get(readiness::show))
        .fallback(web_page::show)
        .method_not_allowed_fallback(async || ApiError::WrongMethod)
        .with_state(Gateway {
            env,
            chunks,
            metadata,
            cluster,
            map,
            web_page: Arc::new(web_page),
            part_size,
            part_slots: Arc::new(Semaphore::new(PARTS_IN_MEMORY)),
        })
}
