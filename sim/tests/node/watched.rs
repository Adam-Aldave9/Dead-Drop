use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use video_env::{BoxFuture, Connection, Listener, Network};

/// What a client sent and got back, if it uses a new connection for every request.
pub type Exchanges = Arc<Mutex<Vec<Arc<Mutex<Exchange>>>>>;

#[derive(Default)]
pub struct Exchange {
    /// The first line of the request.
    pub request: String,
    answer: Vec<u8>,
}

impl Exchange {
    /// The status and the body, once all of it has arrived.
    pub fn answer(&self) -> Option<(u16, &[u8])> {
        let end = self
            .answer
            .windows(4)
            .position(|four| four == b"\r\n\r\n")?;
        let (head, body) = (str::from_utf8(&self.answer[..end]).unwrap(), end + 4);
        let status = head.split(' ').nth(1).unwrap().parse().unwrap();
        let (_, length) = head.split_once("content-length: ").unwrap();
        let length: usize = length.lines().next().unwrap().parse().unwrap();
        Some((status, self.answer.get(body..body + length)?))
    }
}

/// Notes what really goes out and comes back, whatever the client says about it.
pub struct WatchedNetwork {
    pub network: Arc<dyn Network>,
    pub exchanges: Exchanges,
}

struct WatchedStream {
    stream: Connection,
    exchanges: Exchanges,
    exchange: Arc<Mutex<Exchange>>,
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
                exchanges: Arc::clone(&self.exchanges),
                exchange: Arc::default(),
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
        let before = buffer.filled().len();
        let result = Pin::new(&mut self.stream).poll_read(context, buffer);
        let received = &buffer.filled()[before..];
        self.exchange.lock().unwrap().answer.extend(received);
        result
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
            self.exchange.lock().unwrap().request = line;
            let exchange = Arc::clone(&self.exchange);
            self.exchanges.lock().unwrap().push(exchange);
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
