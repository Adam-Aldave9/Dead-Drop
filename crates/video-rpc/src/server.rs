use std::{
    convert::Infallible,
    error::Error,
    io::{self, IoSlice},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures_util::{Stream, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tonic::{
    Status,
    transport::{self, Server, server::Connected},
};
use tracing::{debug, error};
use video_env::Connection;
use video_types::{Analytics, Jobs, LiveLists, Metadata, NodeChunks, StoreError};

use crate::{
    CheckIns, KnownMap, Raft,
    analytics::AnalyticsService,
    chunks::ChunksService,
    jobs::JobsService,
    link::{PING_AFTER, PING_TIME},
    metadata::MetadataService,
    proto::{
        analytics_server::AnalyticsServer, chunks_server::ChunksServer, jobs_server::JobsServer,
        metadata_server::MetadataServer, raft_server::RaftServer,
    },
    raft::{MAX_MESSAGE_SIZE, RaftService},
};

/// What a node offers to the others.
pub struct Services {
    pub chunks: Arc<dyn NodeChunks>,
    /// `None` for a node that keeps no metadata.
    pub metadata: Option<MetadataServices>,
    pub map: Arc<KnownMap>,
}

pub struct MetadataServices {
    pub metadata: Arc<dyn Metadata>,
    pub check_ins: Arc<dyn CheckIns>,
    pub live_lists: Arc<dyn LiveLists>,
    pub jobs: Arc<dyn Jobs>,
    pub raft: Arc<dyn Raft>,
}

impl MetadataServices {
    pub fn of(node: &Arc<impl Metadata + CheckIns + LiveLists + Jobs + Raft + 'static>) -> Self {
        Self {
            metadata: Arc::clone(node) as Arc<_>,
            check_ins: Arc::clone(node) as Arc<_>,
            live_lists: Arc::clone(node) as Arc<_>,
            jobs: Arc::clone(node) as Arc<_>,
            raft: Arc::clone(node) as Arc<_>,
        }
    }
}

/// Answers other nodes until `shutdown` completes, then waits for the calls that are still
/// running. The caller has to limit that wait.
pub async fn serve(
    connections: impl Stream<Item = Connection>,
    services: Services,
    shutdown: impl Future<Output = ()>,
) -> Result<(), transport::Error> {
    let jobs = services.metadata.as_ref();
    let jobs = jobs.map(|metadata| JobsServer::new(JobsService(Arc::clone(&metadata.jobs))));
    let (raft, metadata) = services.metadata.map(serve_metadata).unzip();
    let chunks = ChunksService::new(services.chunks, services.map);
    server()
        .add_optional_service(raft)
        .add_optional_service(metadata)
        .add_optional_service(jobs)
        .add_service(ChunksServer::new(chunks))
        .serve_with_incoming_shutdown(accepted(connections), shutdown)
        .await
}

/// The same for the node that counts the events. It offers nothing else.
pub async fn serve_analytics(
    connections: impl Stream<Item = Connection>,
    analytics: Arc<dyn Analytics>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), transport::Error> {
    server()
        .add_service(AnalyticsServer::new(AnalyticsService(analytics)))
        .serve_with_incoming_shutdown(accepted(connections), shutdown)
        .await
}

/// Without the pings, a caller that vanished would hold its half-sent chunk forever.
fn server() -> Server {
    Server::builder()
        .http2_keepalive_interval(Some(PING_AFTER))
        .http2_keepalive_timeout(Some(PING_TIME))
}

fn accepted(
    connections: impl Stream<Item = Connection>,
) -> impl Stream<Item = Result<Accepted, Infallible>> {
    connections.map(|connection| Ok(Accepted(connection)))
}

fn serve_metadata(
    services: MetadataServices,
) -> (RaftServer<RaftService>, MetadataServer<MetadataService>) {
    let raft = RaftServer::new(RaftService(Arc::clone(&services.raft)));
    let metadata = MetadataService {
        metadata: services.metadata,
        check_ins: services.check_ins,
        live_lists: services.live_lists,
        raft: services.raft,
    };
    (
        raft.max_decoding_message_size(MAX_MESSAGE_SIZE),
        MetadataServer::new(metadata),
    )
}

/// The caller only learns that it failed. The reason stays in this node's log.
pub(crate) fn failure(error: &StoreError) -> Status {
    let reason = error as &dyn Error;
    if let StoreError::Unavailable(_) = error {
        debug!(error = reason, "cannot answer another node right now");
        Status::unavailable(error.to_string())
    } else {
        error!(error = reason, "cannot answer another node");
        Status::internal(error.to_string())
    }
}

/// A connection in the form that tonic accepts.
struct Accepted(Connection);

impl Connected for Accepted {
    type ConnectInfo = ();

    fn connect_info(&self) {}
}

impl AsyncRead for Accepted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(context, buffer)
    }
}

impl AsyncWrite for Accepted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(context, data)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        data: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write_vectored(context, data)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(context)
    }
}
