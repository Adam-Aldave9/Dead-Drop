//! Plays videos from a small server in memory. Time is simulated, so minutes pass at once.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    future::pending,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use reel_cli::{RequestError, Stall, WatchError, Watched, watch};
use reel_env::{BoxFuture, Connection, Env, Listener, Network};
use reel_types::{Quality, VideoId};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex},
    time::Instant,
};

const SMALL: Quality = Quality::new(360);
const LARGE: Quality = Quality::new(720);
const VIDEO: VideoId = VideoId::from_bytes([7; 16]);
const SEGMENTS: usize = 10;
const SEGMENT: Duration = Duration::from_secs(6);
const LENGTH: Duration = Duration::from_secs(60);
const BUFFER: Duration = Duration::from_secs(12);
/// tokio rounds every wait up to a millisecond.
const ROUNDING: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Copy)]
enum Fault {
    Unreachable,
    Refused(u16),
    Silent,
    /// The connection ends in the middle of the answer.
    Cut,
    /// The answer stops in the middle, and the connection stays open.
    HalfSilent,
}

/// Decides from the host, the path and the time since the start.
type Faults = fn(&str, &str, Duration) -> Option<Fault>;

struct Request {
    path: String,
    at: Duration,
}

struct Site {
    files: BTreeMap<String, Bytes>,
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

async fn answer(site: Arc<Site>, host: String, mut stream: DuplexStream) {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        request.push(stream.read_u8().await.unwrap());
    }
    let request = String::from_utf8(request).unwrap();
    let path = request.split(' ').nth(1).unwrap().to_owned();
    let at = site.start.elapsed();
    let fault = (site.faults)(&host, &path, at);
    let body = site.files.get(&path).cloned();
    site.requests.lock().unwrap().push(Request { path, at });

    let (status, body) = match (fault, body) {
        (Some(Fault::Unreachable), _) => return,
        (Some(Fault::Silent), _) => pending().await,
        (Some(Fault::Refused(status)), _) => (status, Bytes::new()),
        (_, Some(body)) => (200, body),
        (_, None) => (404, Bytes::new()),
    };
    let head = format!(
        "HTTP/1.1 {status} \r\ncontent-length: {}\r\n\r\n",
        body.len()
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

struct Played {
    result: Result<Watched, WatchError>,
    took: Duration,
    received: Vec<(String, Bytes)>,
    requests: Vec<Request>,
}

fn folder() -> String {
    format!("/v1/videos/{VIDEO}")
}

/// One minute in two sizes. The second half has another init segment.
fn files(sound: Option<Duration>) -> BTreeMap<String, Bytes> {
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

async fn play(files: BTreeMap<String, Bytes>, quality: Option<Quality>, faults: Faults) -> Played {
    let mut env = Env::real();
    let start = env.clock.instant();
    let site = Arc::new(Site {
        files,
        start,
        faults,
        requests: Mutex::default(),
    });
    env.network = Arc::new(Memory(Arc::clone(&site)));
    let received = Mutex::new(Vec::new());
    let note = |path: &str, data: &Bytes| {
        let mut received = received.lock().unwrap();
        received.push((path.to_owned(), data.clone()));
    };
    let gateways = "http://a:1,http://b:1".parse().unwrap();
    let watching = watch(env.clone(), gateways, VIDEO, quality, note);
    let result = env.timeout(LENGTH * 10, watching).await.unwrap();
    let requests = std::mem::take(&mut *site.requests.lock().unwrap());
    Played {
        result,
        took: start.elapsed(),
        received: received.into_inner().unwrap(),
        requests,
    }
}

fn assert_close(time: Duration, expected: Duration) {
    assert!(
        time.abs_diff(expected) <= ROUNDING,
        "{time:?}, not {expected:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_video_plays_at_its_own_speed_with_a_short_buffer() {
    let files = files(Some(SEGMENT));
    let played = play(files.clone(), None, |_, _, _| None).await;
    let watched = played.result.unwrap();
    let expected = Watched {
        qualities: BTreeSet::from([SMALL, LARGE]),
        has_sound: true,
        length: LENGTH,
        stalls: Vec::new(),
    };
    assert_eq!(watched, expected);
    assert_close(played.took, LENGTH);

    for track in ["720p", "sound"] {
        let folder = format!("{}/hls/1/{track}/", folder());
        for number in 0..SEGMENTS {
            let path = format!("{folder}{number}.m4s");
            let asked = played.requests.iter().find(|request| request.path == path);
            let earliest = (SEGMENT * number as u32).saturating_sub(BUFFER);
            assert_close(asked.unwrap().at, earliest);
        }
        let received = played.received.iter();
        let received = received.filter(|(path, _)| path.starts_with(&folder));
        let names: Vec<_> = received.map(|(path, _)| &path[folder.len()..]).collect();
        let expected = [
            "init-0.mp4",
            "0.m4s",
            "1.m4s",
            "2.m4s",
            "3.m4s",
            "4.m4s",
            "init-1.mp4",
            "5.m4s",
            "6.m4s",
            "7.m4s",
            "8.m4s",
            "9.m4s",
        ];
        assert_eq!(names, expected);
    }
    assert_eq!(played.received.len(), 24);
    assert!(
        played
            .received
            .iter()
            .all(|(path, data)| files[path] == data)
    );
}

#[tokio::test(start_paused = true)]
async fn any_size_can_be_chosen() {
    let played = play(files(None), Some(SMALL), |_, _, _| None).await;
    assert!(!played.result.unwrap().has_sound);
    assert!(
        played
            .received
            .iter()
            .all(|(path, _)| path.contains("/360p/"))
    );

    let played = play(files(None), Some(Quality::new(480)), |_, _, _| None).await;
    assert!(matches!(played.result, Err(WatchError::NoSuchQuality)));
}

#[tokio::test(start_paused = true)]
async fn a_lost_gateway_does_not_stop_the_video() {
    let lost: [Faults; 5] = [
        |host, _, at| (host == "a" && at.as_secs() >= 10).then_some(Fault::Unreachable),
        |host, _, at| (host == "a" && at.as_secs() >= 10).then_some(Fault::Refused(503)),
        |host, _, at| (host == "a" && at.as_secs() >= 10).then_some(Fault::Silent),
        |host, _, at| (host == "a" && at.as_secs() >= 10).then_some(Fault::Cut),
        |host, _, at| (host == "a" && at.as_secs() >= 10).then_some(Fault::HalfSilent),
    ];
    let files = files(Some(SEGMENT));
    for faults in lost {
        let played = play(files.clone(), None, faults).await;
        assert_eq!(played.result.unwrap().stalls, []);
        assert_close(played.took, LENGTH);
        assert_eq!(played.received.len(), 24);
        assert!(
            played
                .received
                .iter()
                .all(|(path, data)| files[path] == data)
        );
    }
}

/// The third segment ends at 18 seconds, and the fourth comes at 6. The next is due at 12.
/// Every try costs 3 seconds and a pause of one, so the first to succeed is the one at 32.
#[tokio::test(start_paused = true)]
async fn a_video_that_runs_dry_stands_still_until_the_next_segment() {
    let silent: [Faults; 3] = [
        |_, _, at| (10..30).contains(&at.as_secs()).then_some(Fault::Silent),
        |_, path, at| {
            (path.contains("sound") && (10..30).contains(&at.as_secs())).then_some(Fault::Silent)
        },
        |_, path, at| {
            (path.contains("720p") && (10..30).contains(&at.as_secs())).then_some(Fault::Silent)
        },
    ];
    for faults in silent {
        let played = play(files(Some(SEGMENT)), None, faults).await;
        let stalls = played.result.unwrap().stalls;
        let [Stall { at, lasted }] = stalls[..] else {
            panic!("{stalls:?}");
        };
        assert_eq!(at, Duration::from_secs(24));
        assert_close(lasted, Duration::from_secs(8));
        assert_close(played.took, LENGTH + lasted);
    }
}

#[tokio::test(start_paused = true)]
async fn waiting_for_the_first_segment_is_not_a_stall() {
    let slow: [Faults; 2] = [
        |_, _, at| (at.as_secs() < 5).then_some(Fault::Silent),
        |_, path, at| (path.contains("sound") && at.as_secs() < 5).then_some(Fault::Silent),
    ];
    for faults in slow {
        let played = play(files(Some(SEGMENT)), None, faults).await;
        assert_eq!(played.result.unwrap().stalls, []);
        assert_close(played.took, LENGTH + Duration::from_secs(8));
    }
}

#[tokio::test(start_paused = true)]
async fn a_gateway_may_hear_of_a_new_version_late() {
    let faults: Faults =
        |_, path, at| (path.contains("/hls/") && at.as_secs() < 2).then_some(Fault::Refused(404));
    let played = play(files(Some(SEGMENT)), None, faults).await;
    assert_eq!(played.result.unwrap().stalls, []);
    assert_close(played.took, LENGTH + Duration::from_secs(2));
}

#[tokio::test(start_paused = true)]
async fn a_sound_that_ends_early_holds_up_nothing() {
    let played = play(files(Some(SEGMENT / 2)), None, |_, _, _| None).await;
    let watched = played.result.unwrap();
    assert_eq!((watched.length, watched.stalls), (LENGTH, Vec::new()));
}

#[tokio::test(start_paused = true)]
async fn a_viewer_asks_only_so_often() {
    let faults: Faults = |_, _, at| (at.as_secs() >= 10).then_some(Fault::Refused(503));
    let played = play(files(None), None, faults).await;
    let Err(WatchError::Stopped(RequestError::Refused(refusal))) = played.result else {
        panic!("{:?}", played.result);
    };
    assert_eq!(refusal.status, 503);
    let refused = played
        .requests
        .iter()
        .filter(|request| request.at.as_secs() >= 10);
    assert_eq!(refused.count(), 11);
    assert_close(played.took, Duration::from_secs(22));
}
