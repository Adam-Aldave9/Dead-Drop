use std::{
    convert::Infallible,
    io,
    net::Ipv4Addr,
    ops::Range,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use bytes::Bytes;
use futures_util::TryStreamExt;
use http_body_util::{BodyExt, Empty, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    Method, Request, Response, StatusCode,
    body::Frame,
    header::{ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, HeaderValue, RANGE},
    http,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::task::JoinSet;
use tracing::{debug, warn};
use video_env::{Env, Listener};
use video_rpc::RangeReader;
use video_types::{Chunks, Object, StoreError};

const PAUSE_AFTER_ERROR: Duration = Duration::from_millis(100);

type Body = UnsyncBoxBody<Bytes, io::Error>;

/// Serves one original over HTTP, at an address on this machine that nobody can guess. It stops when
/// it is dropped.
pub(crate) struct Source {
    address: String,
    original: Arc<Original>,
    _server: JoinSet<()>,
}

struct Original {
    path: String,
    chunks: Arc<dyn Chunks>,
    object: Arc<Object>,
    failure: Mutex<Option<StoreError>>,
}

impl Source {
    pub(crate) async fn open(
        env: &Env,
        chunks: Arc<dyn Chunks>,
        object: Object,
    ) -> io::Result<Self> {
        let listener = env.network.listen((Ipv4Addr::LOCALHOST, 0).into()).await?;
        let path = format!("/{:032x}", u128::from_be_bytes(env.random_bytes()));
        let address = format!("http://{}{path}", listener.local_addr()?);
        let original = Arc::new(Original {
            path,
            chunks,
            object: Arc::new(object),
            failure: Mutex::default(),
        });
        let mut server = JoinSet::new();
        server.spawn(serve(env.clone(), listener, Arc::clone(&original)));
        Ok(Self {
            address,
            original,
            _server: server,
        })
    }

    pub(crate) fn address(&self) -> &str {
        &self.address
    }

    /// Why a read of the original has failed, if one has. FFmpeg takes such a break for the end of
    /// the file, and can report success.
    pub(crate) fn take_failure(&self) -> Option<StoreError> {
        self.original.failure().take()
    }
}

async fn serve(env: Env, listener: Box<dyn Listener>, original: Arc<Original>) {
    let mut connections = JoinSet::new();
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            Some(_) = connections.join_next() => continue,
        };
        let connection = match accepted {
            Ok((connection, _)) => connection,
            Err(error) => {
                warn!(%error, "cannot accept a connection from FFmpeg");
                env.clock.sleep(PAUSE_AFTER_ERROR).await;
                continue;
            }
        };
        let original = Arc::clone(&original);
        connections.spawn(async move {
            let answer = service_fn(|request| {
                let answer = original.answer(&request);
                async { answer }
            });
            let served = http1::Builder::new().serve_connection(TokioIo::new(connection), answer);
            if let Err(error) = served.await {
                // FFmpeg does this whenever it jumps to another place in the file.
                debug!(%error, "FFmpeg left before the end of an answer");
            }
        });
    }
}

impl Original {
    fn failure(&self) -> MutexGuard<'_, Option<StoreError>> {
        self.failure.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn answer<B>(self: &Arc<Self>, request: &Request<B>) -> http::Result<Response<Body>> {
        if request.uri().path() != self.path {
            return refuse(StatusCode::NOT_FOUND);
        }
        if request.method() != Method::GET {
            return refuse(StatusCode::METHOD_NOT_ALLOWED);
        }
        let size = self.object.size();
        let Some(range) = request.headers().get(RANGE) else {
            return Response::builder()
                .header(ACCEPT_RANGES, "bytes")
                .header(CONTENT_LENGTH, size)
                .body(self.read(0..size));
        };
        let Some(range) = parse(range, size) else {
            return refuse(StatusCode::BAD_REQUEST);
        };
        if range.is_empty() {
            return Response::builder()
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(CONTENT_RANGE, format!("bytes */{size}"))
                .body(nothing());
        }
        let shown = format!("bytes {}-{}/{size}", range.start, range.end - 1);
        Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(CONTENT_RANGE, shown)
            .header(CONTENT_LENGTH, range.end - range.start)
            .body(self.read(range))
    }

    fn read(self: &Arc<Self>, bytes: Range<u64>) -> Body {
        let object = Arc::clone(&self.object);
        let pieces = RangeReader::new(Arc::clone(&self.chunks), object, bytes);
        let original = Arc::clone(self);
        let pieces = pieces.map_ok(Frame::data).map_err(move |error| {
            original.failure().get_or_insert(error);
            io::Error::other("the original cannot be read")
        });
        StreamBody::new(pieces).boxed_unsync()
    }
}

fn refuse(status: StatusCode) -> http::Result<Response<Body>> {
    Response::builder().status(status).body(nothing())
}

fn nothing() -> Body {
    Empty::new()
        .map_err(|never: Infallible| match never {})
        .boxed_unsync()
}

/// Reads `bytes=<first>-` and `bytes=<first>-<last>`, which is all that FFmpeg sends. The result is
/// empty if it begins behind the end of the file.
fn parse(range: &HeaderValue, size: u64) -> Option<Range<u64>> {
    let (first, last) = range
        .to_str()
        .ok()?
        .strip_prefix("bytes=")?
        .split_once('-')?;
    let first = first.parse::<u64>().ok()?;
    let end = match last {
        "" => size,
        last => last.parse::<u64>().ok()?.saturating_add(1).min(size),
    };
    Some(first.min(end)..end)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use video_types::{ChunkCopy, ChunkId, Homes, NodeId, Reply};

    use super::*;

    const PIECES: [&[u8]; 4] = [b"0123", b"4567", b"89ab", b"cd"];

    struct Stored(BTreeMap<ChunkId, &'static [u8]>);

    impl Chunks for Stored {
        fn put(&self, _: ChunkId, _: Bytes) -> Reply<'_, ()> {
            unreachable!()
        }

        fn get(&self, id: ChunkId, _: Homes) -> Reply<'_, ChunkCopy> {
            let node = NodeId::new(1);
            let found = self.0.get(&id).copied().map(Bytes::from_static);
            let copy = found.map(|data| ChunkCopy { node, data });
            Box::pin(async move { copy.ok_or(StoreError::NotFound(id)) })
        }

        fn confirm(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
            unreachable!()
        }
    }

    async fn open(pieces: &[&'static [u8]]) -> Source {
        let stored = pieces.iter().map(|piece| (ChunkId::of(piece), *piece));
        let object = Object::new(14, 4, PIECES.map(ChunkId::of).to_vec()).unwrap();
        let chunks = Arc::new(Stored(stored.collect()));
        Source::open(&Env::real(), chunks, object).await.unwrap()
    }

    /// Returns the head and the body of the answer.
    async fn ask(source: &Source, method: &str, path: &str, range: &str) -> (String, String) {
        let address = source.address().strip_prefix("http://").unwrap();
        let (host, secret) = address.split_once('/').unwrap();
        let (host, port) = host.split_once(':').unwrap();
        let connected = Env::real()
            .network
            .connect(host, port.parse().unwrap())
            .await;
        let mut connection = connected.unwrap();
        let path = path.replace("SECRET", secret);
        let request =
            format!("{method} {path} HTTP/1.1\r\nHost: here\r\n{range}Connection: close\r\n\r\n");
        connection.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        // It ends early if the original cannot be read.
        let _ = connection.read_to_string(&mut answer).await;
        let (head, body) = answer.split_once("\r\n\r\n").unwrap();
        (head.to_lowercase(), body.to_owned())
    }

    #[tokio::test]
    async fn it_answers_byte_ranges() {
        let source = open(&PIECES).await;
        for (range, status, shown, body) in [
            ("", "200 ok", "accept-ranges: bytes", "0123456789abcd"),
            (
                "Range: bytes=0-\r\n",
                "206",
                "bytes 0-13/14",
                "0123456789abcd",
            ),
            ("Range: bytes=5-\r\n", "206", "bytes 5-13/14", "56789abcd"),
            ("Range: bytes=3-8\r\n", "206", "bytes 3-8/14", "345678"),
            ("Range: bytes=13-99\r\n", "206", "bytes 13-13/14", "d"),
            ("Range: bytes=14-\r\n", "416", "bytes */14", ""),
            ("Range: bytes=5-3\r\n", "416", "bytes */14", ""),
            ("Range: bytes=-5\r\n", "400", "", ""),
            ("Range: bytes=0-1,4-5\r\n", "400", "", ""),
        ] {
            let (head, answered) = ask(&source, "GET", "/SECRET", range).await;
            assert!(
                head.starts_with(&format!("http/1.1 {status}")),
                "{range}: {head}"
            );
            assert!(head.contains(shown), "{range}: {head}");
            assert!(
                head.contains(&format!("content-length: {}", body.len())),
                "{head}"
            );
            assert_eq!(answered, body, "{range}");
        }
        assert!(source.take_failure().is_none());
    }

    #[tokio::test]
    async fn it_answers_nothing_else() {
        let source = open(&PIECES).await;
        for (method, path, status) in [
            ("GET", "/", "404"),
            ("GET", "/SECRET/", "404"),
            ("GET", "/../SECRET", "404"),
            ("POST", "/SECRET", "405"),
        ] {
            let (head, body) = ask(&source, method, path, "").await;
            assert!(
                head.starts_with(&format!("http/1.1 {status}")),
                "{path}: {head}"
            );
            assert_eq!(body, "");
        }
        let other = open(&PIECES).await;
        assert_ne!(source.address(), other.address());
    }

    #[tokio::test]
    async fn a_lost_chunk_cuts_the_answer_and_is_reported() {
        let source = open(&[PIECES[0], PIECES[1], PIECES[3]]).await;
        let (head, body) = ask(&source, "GET", "/SECRET", "").await;
        assert!(head.contains("content-length: 14"), "{head}");
        assert!("01234567".starts_with(&body), "{body}");
        let failure = source.take_failure();
        assert!(
            matches!(failure, Some(StoreError::NotFound(id)) if id == ChunkId::of(PIECES[2])),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn it_stops_when_it_is_dropped() {
        let source = open(&PIECES).await;
        let address = source.address().to_owned();
        let port = address.split([':', '/']).nth(4).unwrap().parse().unwrap();
        drop(source);
        tokio::task::yield_now().await;
        let refused = Env::real().network.connect("127.0.0.1", port).await;
        assert!(refused.is_err());
    }
}
