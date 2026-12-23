use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use reel_env::{BoxFuture, Connection, Listener, Network};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// The first line of each request, for a client that uses a new connection every time.
pub type Requests = Arc<Mutex<Vec<String>>>;

/// Notes what really goes out, whatever the client says about it.
pub struct WatchedNetwork {
    pub network: Arc<dyn Network>,
    pub requests: Requests,
}

struct WatchedStream {
    stream: Connection,
    requests: Requests,
    started: bool,
}

impl Network for WatchedNetwork {
    fn listen(&self, address: SocketAddr) -> BoxFuture<'_, io::Result<Box<dyn Listener>>> {
        self.network.listen(address)
    }

    fn connect<'a>(&'a self, host: &'a str, port: u16) -> BoxFuture<'a, io::Result<Connection>> {
        Box::pin(async move {
            Ok(Box::new(WatchedStream {
                stream: self.network.connect(host, port).await?,
                requests: Arc::clone(&self.requests),
                started: false,
            }) as Connection)
        })
    }
}

impl AsyncRead for WatchedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(context, buffer)
    }
}

impl AsyncWrite for WatchedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if !self.started {
            self.started = true;
            let line = data.split(|byte| *byte == b'\r').next().unwrap();
            let line = String::from_utf8(line.to_vec()).unwrap();
            self.requests.lock().unwrap().push(line);
        }
        Pin::new(&mut self.stream).poll_write(context, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }
}
