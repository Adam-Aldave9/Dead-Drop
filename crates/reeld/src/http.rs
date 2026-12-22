use std::{
    io::{self, ErrorKind},
    net::SocketAddr,
    time::Duration,
};

use reel_env::{Connection, Env, Listener};
use tracing::warn;

const PAUSE_AFTER_ERROR: Duration = Duration::from_secs(1);

/// Lets axum accept connections from any `reel-env` network.
pub(crate) struct HttpListener {
    env: Env,
    listener: Box<dyn Listener>,
}

impl HttpListener {
    pub(crate) fn new(env: Env, listener: Box<dyn Listener>) -> Self {
        Self { env, listener }
    }
}

impl axum::serve::Listener for HttpListener {
    type Io = Connection;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Connection, SocketAddr) {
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

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }
}

fn client_gave_up(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::ConnectionRefused | ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset
    )
}
