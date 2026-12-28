use std::{
    io::{self, ErrorKind},
    net::SocketAddr,
    time::Duration,
};

use anyhow::Context;
use futures_util::{Stream, stream};
use tracing::warn;
use video_env::{Connection, Env, Listener};

const PAUSE_AFTER_ERROR: Duration = Duration::from_secs(1);

/// Accepts connections from any `video-env` network, for axum and for tonic.
pub(crate) struct NodeListener {
    env: Env,
    listener: Box<dyn Listener>,
}

impl NodeListener {
    pub(crate) async fn bind(env: &Env, address: SocketAddr) -> anyhow::Result<Self> {
        let listener = env.network.listen(address).await;
        Ok(Self {
            env: env.clone(),
            listener: listener.with_context(|| format!("cannot listen on {address}"))?,
        })
    }

    pub(crate) fn address(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub(crate) fn connections(self) -> impl Stream<Item = Connection> {
        stream::unfold(self, |listener| async move {
            let (connection, _) = listener.next().await;
            Some((connection, listener))
        })
    }

    async fn next(&self) -> (Connection, SocketAddr) {
        loop {
            match self.listener.accept().await {
                Ok(accepted) => return accepted,
                Err(error) if client_gave_up(&error) => {}
                Err(error) => {
                    // Usually too many open files, which takes a moment to clear.
                    warn!(%error, "cannot accept a connection");
                    self.env.clock.sleep(PAUSE_AFTER_ERROR).await;
                }
            }
        }
    }
}

impl axum::serve::Listener for NodeListener {
    type Io = Connection;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Connection, SocketAddr) {
        self.next().await
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.address()
    }
}

fn client_gave_up(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::ConnectionRefused | ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset
    )
}
