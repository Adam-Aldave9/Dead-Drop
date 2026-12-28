use std::{
    collections::BTreeMap,
    future::pending,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex},
    time::Instant,
};
use video_env::{BoxFuture, Clock, Connection, Env, Listener, Network};
use video_types::{Quality, VideoId};

pub const SMALL: Quality = Quality::new(360);
pub const LARGE: Quality = Quality::new(720);
pub const VIDEO: VideoId = VideoId::from_bytes([7; 16]);
pub const SEGMENTS: usize = 10;
pub const SEGMENT: Duration = Duration::from_secs(6);
pub const LENGTH: Duration = Duration::from_secs(60);
pub const BUFFER: Duration = Duration::from_secs(12);
/// tokio rounds every wait up to a millisecond.
const ROUNDING: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Copy)]
pub enum Fault {
    Unreachable,
    Refused(u16),
    Silent,
    /// The connection ends in the middle of the answer.
    Cut,
    /// The answer stops in the middle, and the connection stays open.
    HalfSilent,
}

/// Decides from the host, the path and the time since the start.
pub type Faults = fn(&str, &str, Duration) -> Option<Fault>;

pub struct Request {
    pub host: String,
    pub path: String,
    pub at: Duration,
    pub session: Option<String>,
    pub body: Bytes,
}

pub struct Site {
    files: BTreeMap<String, Bytes>,
    clock: Arc<dyn Clock>,
    start: Instant,
    faults: Faults,
    requests: Mutex<Vec<Request>>,
}

#[derive(Clone)]
struct Memory(Arc<Site>);

impl Network for Memory {
    fn listen(&self, _: SocketAddr) -> BoxFuture<'_, io::Result<Box<dyn Listener>>> {
        Box::pin(async { Err(io::ErrorKind::Unsupported.into()) })
    }

    fn connect<'a>(&'a self, host: &'a str, _: u16) -> BoxFuture<'a, io::Result<Connection>> {
        let (client, server) = duplex(64 * 1024);
        tokio::spawn(answer(Arc::clone(&self.0), host.to_owned(), server));
        Box::pin(async { Ok(Box::new(client) as Connection) })
    }
}

/// Three nodes take turns with the segments and init segments of each track.
fn node_of(path: &str) -> Option<u32> {
    let (_, file) = path.rsplit_once('/')?;
    let number = file.trim_start_matches("init-").split_once('.')?.0;
    number.parse().ok().map(|number: u32| number % 3 + 1)
}

async fn answer(site: Arc<Site>, host: String, mut stream: DuplexStream) {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        request.push(stream.read_u8().await.unwrap());
    }
    let request = String::from_utf8(request).unwrap();
    let path = request.split(' ').nth(1).unwrap().to_owned();
    let header = |name: &str| {
        let lines = request.lines().filter_map(|line| line.split_once(": "));
        let mut values = lines.filter_map(|(key, value)| (key == name).then_some(value));
        values.next()
    };
    let size = header("content-length").map_or(0, |size| size.parse().unwrap());
    let mut sent = vec![0; size];
    stream.read_exact(&mut sent).await.unwrap();
    let at = site.time();
    let fault = (site.faults)(&host, &path, at);
    let body = site.files.get(&path).cloned();
    let node = node_of(&path).map(|node| format!("video-node: {node}\r\n"));
    site.requests.lock().unwrap().push(Request {
        host,
        path,
        at,
        session: header("video-session").map(str::to_owned),
        body: sent.into(),
    });

    let (status, body) = match (fault, body) {
        (Some(Fault::Unreachable), _) => return,
        (Some(Fault::Silent), _) => pending().await,
        (Some(Fault::Refused(status)), _) => (status, Bytes::new()),
        (_, Some(body)) => (200, body),
        (_, None) => (404, Bytes::new()),
    };
    let head = format!(
        "HTTP/1.1 {status} \r\ncontent-length: {}\r\n{}\r\n",
        body.len(),
        node.unwrap_or_default()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let sent = match fault {
        Some(Fault::Cut | Fault::HalfSilent) => body.len() / 2,
        _ => body.len(),
    };
    stream.write_all(&body[..sent]).await.unwrap();
    if let Some(Fault::HalfSilent) = fault {
        pending::<()>().await;
    }
}

impl Site {
    pub fn start(files: BTreeMap<String, Bytes>, faults: Faults) -> (Env, Arc<Self>) {
        let mut env = Env::real();
        let site = Arc::new(Self {
            files,
            clock: Arc::clone(&env.clock),
            start: env.clock.instant(),
            faults,
            requests: Mutex::default(),
        });
        env.network = Arc::new(Memory(Arc::clone(&site)));
        (env, site)
    }

    /// Since the start.
    pub fn time(&self) -> Duration {
        self.clock.instant() - self.start
    }

    pub fn requests(&self) -> Vec<Request> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }
}

pub fn folder() -> String {
    format!("/v1/videos/{VIDEO}")
}

/// One minute in two sizes. The second half has another init segment.
pub fn files(sound: Option<Duration>) -> BTreeMap<String, Bytes> {
    let mut master = "#EXTM3U\n".to_owned();
    let mut texts = BTreeMap::new();
    let mut track = |name: &str, segment: Duration| {
        let mut list = "#EXTM3U\n".to_owned();
        for number in 0..SEGMENTS {
            if number % 5 == 0 {
                let init = format!("{name}/init-{}.mp4", number / 5);
                list += &format!("#EXT-X-MAP:URI=\"{init}\"\n");
                texts.insert(init, format!("{name} init {number}"));
            }
            let path = format!("{name}/{number}.m4s");
            list += &format!("#EXTINF:{},\n{path}\n", segment.as_secs_f64());
            texts.insert(path, format!("{name} {number} ").repeat(1_000));
        }
        texts.insert(format!("{name}.m3u8"), list + "#EXT-X-ENDLIST\n");
    };
    if let Some(segment) = sound {
        master += "#EXT-X-MEDIA:TYPE=AUDIO,URI=\"hls/1/sound.m3u8\"\n";
        track("sound", segment);
    }
    for name in ["360p", "720p"] {
        master += &format!("#EXT-X-STREAM-INF:BANDWIDTH=1\nhls/1/{name}.m3u8\n");
        track(name, SEGMENT);
    }
    let folder = folder();
    let texts = texts.into_iter();
    let mut files: BTreeMap<_, _> = texts
        .map(|(path, text)| (format!("{folder}/hls/1/{path}"), Bytes::from(text)))
        .collect();
    files.insert(format!("{folder}/master.m3u8"), master.into());
    files
}

#[track_caller]
pub fn assert_close(time: Duration, expected: Duration) {
    assert!(
        time.abs_diff(expected) <= ROUNDING,
        "{time:?}, not {expected:?}"
    );
}
