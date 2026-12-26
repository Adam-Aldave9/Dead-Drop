//! Sends reports of players to a gateway in memory.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    num::NonZeroU32,
    sync::Arc,
};

use axum::{body::Bytes, serve::Listener};
use reel_env::Env;
use reel_gateway::WebPage;
use reel_rpc::KnownMap;
use reel_types::{
    Change, ChunkCopy, ChunkId, Chunks, Cluster, Encoded, FrameRate, Homes, Metadata, Object,
    Outcome, Plan, Planned, Processing, Progress, Quality, Rendition, Reply, RequestId, Segment,
    StoreError, Timestamp, Timing, Upload, UploadId, Version, VersionNumber, Video, VideoId,
    api::ClusterStatus,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex},
    sync::mpsc,
};

const TALK: VideoId = VideoId::from_bytes([1; 16]);
const NEW: VideoId = VideoId::from_bytes([2; 16]);
const UNKNOWN: VideoId = VideoId::from_bytes([3; 16]);
const SEGMENTS: u32 = 3;
const SESSION: &str = "0123456789abcdef0123456789abcdef";
const MOST_BYTES: usize = 16 * 1024;

/// One video that can be streamed, and one that nobody has processed yet.
struct Library;

fn processing() -> Processing {
    let number = |number| NonZeroU32::new(number).unwrap();
    let small = Quality::new(360);
    let chunk = ChunkId::of(b"chunk");
    let segment = Segment {
        chunk,
        size: 1,
        duration_micros: 6_000_000,
    };
    let part = Encoded {
        init: chunk,
        codec: "avc1.4d401e".into(),
        segments: vec![segment; SEGMENTS as usize],
    };
    let rendition = Rendition {
        width: 640,
        height: 360,
        max_bitrate: 700_000,
    };
    let version = Version {
        qualities: BTreeSet::from([small]),
        has_sound: false,
    };
    Processing {
        progress: Progress::Planned(Planned {
            plan: Plan {
                timing: Timing {
                    origin_micros: 0,
                    frame_rate: FrameRate::Fps30,
                    frames_per_keyframe: number(60),
                    keyframes_per_segment: number(3),
                },
                frames: number(180 * SEGMENTS),
                segments_per_part: number(5),
                renditions: BTreeMap::from([(small, rendition)]),
                sound_bitrate: None,
            },
            sound: None,
            parts: BTreeMap::from([(small, BTreeMap::from([(0, part)]))]),
            versions: BTreeMap::from([(VersionNumber::new(1), version)]),
        }),
        failed: BTreeMap::new(),
    }
}

impl Metadata for Library {
    fn propose(&self, _: RequestId, _: Change) -> Reply<'_, Outcome> {
        Box::pin(async { Err(StoreError::Unavailable("nothing changes here".into())) })
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        Box::pin(async move {
            let video = Video {
                id,
                title: "talk".into(),
                media_type: "video/mp4".into(),
                created_at: Timestamp::from_millis(0),
                original: Object::new(1, 1, vec![ChunkId::of(b"original")]).unwrap(),
            };
            Ok((id != UNKNOWN).then(|| Arc::new(video)))
        })
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn processing(&self, id: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        Box::pin(async move { Ok((id == TALK).then(|| Arc::new(processing()))) })
    }

    fn upload(&self, _: UploadId) -> Reply<'_, Option<Upload>> {
        Box::pin(async { Ok(None) })
    }
}

impl Chunks for Library {
    fn put(&self, _: ChunkId, _: Bytes) -> Reply<'_, ()> {
        Box::pin(async { Err(StoreError::Full) })
    }

    fn get(&self, id: ChunkId, _: Homes) -> Reply<'_, ChunkCopy> {
        Box::pin(async move { Err(StoreError::NotFound(id)) })
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        Box::pin(async move { Ok(vec![None; ids.len()]) })
    }
}

impl Cluster for Library {
    fn status(&self) -> Reply<'_, ClusterStatus> {
        Box::pin(async { Ok(ClusterStatus::default()) })
    }
}

struct Connections(mpsc::Receiver<DuplexStream>);

impl Listener for Connections {
    type Io = DuplexStream;
    type Addr = ();

    async fn accept(&mut self) -> (DuplexStream, ()) {
        (self.0.recv().await.unwrap(), ())
    }

    fn local_addr(&self) -> io::Result<()> {
        Ok(())
    }
}

/// Sends one request to a new gateway, and returns the status and the body of the answer.
async fn send(request: String) -> (u16, String) {
    let env = Env::real();
    let library = Arc::new(Library);
    let router = reel_gateway::router(
        env.clone(),
        library.clone(),
        library.clone(),
        library,
        Arc::new(KnownMap::new(env)),
        WebPage::default(),
        1_000,
    );
    let (connections, accepted) = mpsc::channel(1);
    let (mut stream, server) = duplex(64 * 1024);
    connections.send(server).await.unwrap();
    let serving = tokio::spawn(async { axum::serve(Connections(accepted), router).await });
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    serving.abort();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, body.to_owned())
}

fn head(video: VideoId, session: Option<&str>, length: usize) -> String {
    let session = session.map(|session| format!("Reel-Session: {session}\r\n"));
    format!(
        "POST /v1/videos/{video}/events HTTP/1.1\r\nhost: gateway\r\nconnection: close\r\n\
         content-type: application/json\r\ncontent-length: {length}\r\n{}\r\n",
        session.unwrap_or_default()
    )
}

async fn report(video: VideoId, session: Option<&str>, body: &str) -> (u16, String) {
    send(head(video, session, body.len()) + body).await
}

fn events(events: &[&str]) -> String {
    format!(r#"{{"events":[{}]}}"#, events.join(","))
}

fn play(segment: u32) -> String {
    events(&[&format!(r#"{{"kind":"play","segment":{segment}}}"#)])
}

#[track_caller]
fn assert_refused((status, body): (u16, String), expected: u16, reason: &str) {
    assert_eq!(status, expected, "{body}");
    assert!(body.starts_with(r#"{"error":""#), "{body}");
    assert!(body.contains(reason), "{body}");
}

#[tokio::test]
async fn what_a_player_says_is_accepted() {
    let all = events(&[
        r#"{"kind":"play","segment":0}"#,
        r#"{"kind":"stall","segment":1,"millis":1200}"#,
        r#"{"kind":"seek","from":2,"to":0}"#,
    ]);
    for body in [all, events(&[]), play(SEGMENTS - 1)] {
        assert_eq!(report(TALK, Some(SESSION), &body).await.0, 202, "{body}");
    }
}

#[tokio::test]
async fn a_report_needs_the_session_of_its_viewer() {
    for session in [None, Some(""), Some("7"), Some(&*SESSION.to_uppercase())] {
        let refused = report(TALK, session, &play(0)).await;
        assert_refused(refused, 400, "Reel-Session");
    }
}

#[tokio::test]
async fn only_what_can_be_streamed_can_be_played() {
    let refused = report(UNKNOWN, Some(SESSION), &play(0)).await;
    assert_refused(refused, 404, "no such video");
    let refused = report(NEW, Some(SESSION), &play(0)).await;
    assert_refused(refused, 404, "ready to stream");
}

#[tokio::test]
async fn one_unknown_segment_spoils_a_report() {
    for unknown in [
        r#"{"kind":"play","segment":3}"#,
        r#"{"kind":"stall","segment":3,"millis":1}"#,
        r#"{"kind":"seek","from":3,"to":0}"#,
        r#"{"kind":"seek","from":0,"to":3}"#,
    ] {
        let body = events(&[r#"{"kind":"play","segment":0}"#, unknown]);
        let refused = report(TALK, Some(SESSION), &body).await;
        assert_refused(refused, 422, "no segment 3");
    }
}

#[tokio::test]
async fn a_report_has_a_limited_size() {
    let play_of_the_first = r#"{"kind":"play","segment":0}"#;
    let body = events(&[play_of_the_first; 100]);
    assert_eq!(report(TALK, Some(SESSION), &body).await.0, 202);
    let body = events(&[play_of_the_first; 101]);
    let refused = report(TALK, Some(SESSION), &body).await;
    assert_refused(refused, 413, "at most 100 events");

    let body = format!("{:MOST_BYTES$}", play(0));
    assert_eq!(report(TALK, Some(SESSION), &body).await.0, 202);
    let refused = report(TALK, Some(SESSION), &(body + " ")).await;
    assert_refused(refused, 413, "");
}

#[tokio::test]
async fn anything_else_is_refused() {
    for (body, status) in [
        ("", 400),
        (r#"{"events":["#, 400),
        ("{}", 422),
        (r#"{"events":[{"kind":"pause","segment":0}]}"#, 422),
        (r#"{"events":[{"kind":"play","segment":-1}]}"#, 422),
        (r#"{"events":[{"kind":"play","segment":4294967296}]}"#, 422),
        (r#"{"events":[{"kind":"seek","from":0}]}"#, 422),
    ] {
        let refused = report(TALK, Some(SESSION), body).await;
        assert_refused(refused, status, "");
    }
    let get = head(TALK, Some(SESSION), 0).replacen("POST", "GET", 1);
    assert_refused(send(get).await, 405, "");
}

#[tokio::test(start_paused = true)]
async fn a_report_that_never_arrives_is_given_up() {
    let half = head(TALK, Some(SESSION), 100) + r#"{"events":"#;
    assert_refused(send(half).await, 408, "in time");
}
