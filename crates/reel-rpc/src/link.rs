use std::{
    io::{self, ErrorKind},
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use hyper_util::rt::TokioIo;
use reel_env::{BoxFuture, Connection, Env};
use tonic::{
    codegen::Service,
    transport::{Channel, Endpoint, Uri},
};

use crate::RpcError;

/// Together these find a node that vanished without closing its connections in 5 seconds.
pub(crate) const PING_AFTER: Duration = Duration::from_secs(2);
pub(crate) const PING_TIME: Duration = Duration::from_secs(3);

const CONNECT_TIME: Duration = Duration::from_secs(2);
/// Covers both attempts of a call.
pub(crate) const CALL_TIME: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("a node's address must look like 10.0.0.1:9000, not {0:?}")]
pub struct InvalidAddress(String);

/// A connection to one node. It opens with the first call, and again after it fails.
pub(crate) struct Link {
    env: Env,
    channel: Channel,
    /// Every running call holds a clone, so the count shows how many there are.
    running: Arc<()>,
}

impl Link {
    pub(crate) fn new(env: Env, address: &str) -> Result<Self, InvalidAddress> {
        let invalid = || InvalidAddress(address.to_owned());
        let endpoint = Endpoint::from_shared(format!("http://{address}")).map_err(|_| invalid())?;
        let (host, port) = address.rsplit_once(':').ok_or_else(invalid)?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        if host.is_empty() {
            return Err(invalid());
        }
        let connector = Connector {
            env: env.clone(),
            host: host.into(),
            port: port.parse().map_err(|_| invalid())?,
        };
        let channel = endpoint
            .http2_keep_alive_interval(PING_AFTER)
            .keep_alive_timeout(PING_TIME)
            .keep_alive_while_idle(true)
            // h2 remembers cancelled calls for 5 seconds by the real clock, so simulations could
            // not be repeated. Without that limit it still remembers at most 8,192.
            .http2_reset_stream_duration(Duration::MAX)
            .connect_with_connector_lazy(connector);
        Ok(Self {
            env,
            channel,
            running: Arc::default(),
        })
    }

    pub(crate) fn running_calls(&self) -> usize {
        Arc::strong_count(&self.running) - 1
    }

    pub(crate) fn channel(&self) -> Channel {
        self.channel.clone()
    }

    pub(crate) async fn once<T>(
        &self,
        limit: Duration,
        attempt: impl Future<Output = Result<T, RpcError>>,
    ) -> Result<T, RpcError> {
        let _running = Arc::clone(&self.running);
        self.env.timeout(limit, attempt).await?
    }

    /// Sends the same request once more if the connection fails, because the node may only
    /// have restarted. It does so at once: a caller with other nodes to ask should not wait.
    pub(crate) async fn call<R: Clone, T, F>(
        &self,
        request: R,
        attempt: impl Fn(Channel, R) -> F,
    ) -> Result<T, RpcError>
    where
        F: Future<Output = Result<T, RpcError>>,
    {
        self.once(CALL_TIME, async {
            match attempt(self.channel(), request.clone()).await {
                Err(RpcError::Connection(_)) => attempt(self.channel(), request).await,
                result => result,
            }
        })
        .await
    }

    pub(crate) async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, RpcError> {
        Ok(self.env.blocking(work).await?)
    }
}

struct Connector {
    env: Env,
    host: Arc<str>,
    port: u16,
}

impl Service<Uri> for Connector {
    type Response = TokioIo<Connection>;
    type Error = io::Error;
    type Future = BoxFuture<'static, io::Result<TokioIo<Connection>>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: Uri) -> Self::Future {
        let (env, host, port) = (self.env.clone(), Arc::clone(&self.host), self.port);
        Box::pin(async move {
            let connecting = env.network.connect(&host, port);
            let connected = env.timeout(CONNECT_TIME, connecting).await;
            let stream =
                connected.map_err(|error| io::Error::new(ErrorKind::TimedOut, error))??;
            Ok(TokioIo::new(stream))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_address_needs_a_host_and_a_port() {
        let env = Env::real();
        for address in ["10.0.0.1:9000", "reeld-1:9000", "[::1]:9000"] {
            assert!(Link::new(env.clone(), address).is_ok(), "{address}");
        }
        for address in ["", "reeld-1", ":9000", "reeld-1:", "reeld-1:99999", "a b:1"] {
            let refused = Link::new(env.clone(), address).err();
            assert_eq!(refused, Some(InvalidAddress(address.into())));
        }
    }
}
