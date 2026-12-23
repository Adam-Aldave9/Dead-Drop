use std::{
    convert::Infallible,
    error::Error,
    io::{self, IoSlice},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures_util::{Stream, StreamExt};
use reel_env::Connection;
use reel_types::{Chunks, Metadata, StoreError};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tonic::{
    Status,
    transport::{self, Server, server::Connected},
};
use tracing::{debug, error};

use crate::{
    CheckIns, KnownMap, Raft,
    chunks::ChunksService,
    link::{PING_AFTER, PING_TIME},
    metadata::MetadataService,
    proto::{
        chunks_server::ChunksServer, metadata_server::MetadataServer, raft_server::RaftServer,
    },
    raft::{MAX_MESSAGE_SIZE, RaftService},
};

/// What a node offers to the others.
pub struct Services {
    pub chunks: Arc<dyn Chunks>,
    pub metadata: Arc<dyn Metadata>,
    pub check_ins: Arc<dyn CheckIns>,
    pub raft: Arc<dyn Raft>,
    pub map: Arc<KnownMap>,
}

/// Answers other nodes until `shutdown` completes, then waits for the calls that are still
/// running. The caller has to limit that wait.
pub async fn serve(
    connections: impl Stream<Item = Connection>,
    services: Services,
    shutdown: impl Future<Output = ()>,
) -> Result<(), transport::Error> {
    let raft = RaftServer::new(RaftService(services.raft));
    let metadata = MetadataService {
        metadata: services.metadata,
        check_ins: services.check_ins,
    };
    let chunks = ChunksService {
        chunks: services.chunks,
        map: services.map,
    };
    // Without the pings, a caller that vanished would hold its half-sent chunk forever.
    Server::builder()
        .http2_keepalive_interval(Some(PING_AFTER))
        .http2_keepalive_timeout(Some(PING_TIME))
        .add_service(raft.max_decoding_message_size(MAX_MESSAGE_SIZE))
        .add_service(MetadataServer::new(metadata))
        .add_service(ChunksServer::new(chunks))
        .serve_with_incoming_shutdown(
            connections.map(|connection| Ok::<_, Infallible>(Accepted(connection))),
            shutdown,
        )
        .await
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
