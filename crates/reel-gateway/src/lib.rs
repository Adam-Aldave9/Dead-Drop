//! The HTTP API and the web page. They reach chunks, metadata and the cluster only through their
//! traits, so they never need to know how many nodes are behind them.

mod analytics;
mod cluster;
mod error;
mod events;
mod hls;
#[cfg(feature = "sim")]
mod mistake;
mod owner;
mod playback;
mod playlists;
mod port;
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
    middleware,
    routing::{get, post, put},
};
use reel_env::Env;
use reel_rpc::KnownMap;
use reel_types::{Analytics, Chunks, Cluster, EventLog, Metadata};
use tokio::sync::Semaphore;

use error::ApiError;
#[cfg(feature = "sim")]
pub use mistake::Mistake;
use port::Port;
pub use web_page::{WebPage, WebPageError};

/// More uploads than this wait for their turn.
const PARTS_IN_MEMORY: usize = 32;
const BODY_TIME: Duration = Duration::from_secs(60);
/// For caches, if an address always stands for the same bytes.
const FOR_GOOD: &str = "public, max-age=31536000, immutable";

#[derive(Clone)]
struct Gateway {
    env: Env,
    port: Port,
    chunks: Arc<dyn Chunks>,
    metadata: Arc<dyn Metadata>,
    cluster: Arc<dyn Cluster>,
    map: Arc<KnownMap>,
    events: Option<Arc<dyn EventLog>>,
    analytics: Option<Arc<dyn Analytics>>,
    web_page: Arc<WebPage>,
    part_size: u32,
    part_slots: Arc<Semaphore>,
    #[cfg(feature = "sim")]
    mistake: Option<Mistake>,
}

/// What the gateway needs from the rest of the node.
pub struct Services {
    pub chunks: Arc<dyn Chunks>,
    pub metadata: Arc<dyn Metadata>,
    pub cluster: Arc<dyn Cluster>,
    pub map: Arc<KnownMap>,
    /// Empty if the node runs without an event log. Then nobody counts viewers or plays.
    pub events: Option<Arc<dyn EventLog>>,
    /// Empty if the cluster has no analytics node. Then nobody can ask for those counts.
    pub analytics: Option<Arc<dyn Analytics>>,
}

impl Gateway {
    fn new(env: Env, services: Services, web_page: WebPage, part_size: u32) -> Self {
        let Services {
            chunks,
            metadata,
            cluster,
            map,
            events,
            analytics,
        } = services;
        Self {
            env,
            port: Port::Public,
            chunks,
            metadata,
            cluster,
            map,
            events,
            analytics,
            web_page: Arc::new(web_page),
            part_size,
            part_slots: Arc::new(Semaphore::new(PARTS_IN_MEMORY)),
            #[cfg(feature = "sim")]
            mistake: None,
        }
    }
}

/// One gateway behind two ports. The parts of uploads that it keeps in memory count for both.
pub struct Routers {
    /// For everyone. It never lists videos or shows the cluster, and only the uploader of a video
    /// can delete or process it.
    pub public: Router,
    /// For whoever runs Reel. It asks for no key and does everything that the public one does.
    pub admin: Router,
}

/// Every part of an upload but the last must have exactly `part_size` bytes.
pub fn routers(env: Env, services: Services, web_page: WebPage, part_size: u32) -> Routers {
    Gateway::new(env, services, web_page, part_size).routers()
}

/// The same for a gateway that makes this mistake, if any.
#[cfg(feature = "sim")]
pub fn routers_with_mistake(
    env: Env,
    services: Services,
    web_page: WebPage,
    part_size: u32,
    mistake: Option<Mistake>,
) -> Routers {
    let gateway = Gateway {
        mistake,
        ..Gateway::new(env, services, web_page, part_size)
    };
    gateway.routers()
}

impl Gateway {
    fn routers(self) -> Routers {
        let admin = Self {
            port: Port::Admin,
            ..self.clone()
        };
        let admin_routes = shared_routes()
            .route("/v1/videos", get(videos::list))
            .route("/v1/cluster", get(cluster::show))
            .route("/v1/cluster/viewers", get(analytics::viewers))
            .route("/v1/cluster/events", get(analytics::timeline));
        Routers {
            public: with_fallbacks(shared_routes()).with_state(self),
            admin: with_fallbacks(admin_routes)
                .layer(middleware::from_fn(port::refuse_domain_names))
                .with_state(admin),
        }
    }
}

fn shared_routes() -> Router<Gateway> {
    Router::new()
        .route("/v1/uploads", post(uploads::open))
        .route("/v1/uploads/{id}/parts/{n}", put(uploads::store_part))
        .route("/v1/uploads/{id}/commit", post(uploads::commit))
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
            post(reports::receive).layer(DefaultBodyLimit::max(reports::MOST_BYTES)),
        )
        .route("/v1/videos/{id}/replays", get(analytics::replays))
        .route("/readyz", get(readiness::show))
}

/// Comes after the routes, because a wrong method is noticed only for those that are there already.
fn with_fallbacks(routes: Router<Gateway>) -> Router<Gateway> {
    routes
        .fallback(web_page::show)
        .method_not_allowed_fallback(async || ApiError::WrongMethod)
}
