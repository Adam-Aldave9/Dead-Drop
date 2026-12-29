use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    num::NonZeroU32,
    sync::Arc,
};

use axum::{Router, body::Bytes, serve::Listener};
use futures_util::FutureExt;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex},
    sync::mpsc,
};
use video_env::Env;
use video_events::{Faults, MemoryLog};
use video_gateway::{Routers, Services, Sizes, WebPage};
use video_rpc::KnownMap;
use video_types::{
    Change, ChunkCopy, ChunkId, Chunks, Cluster, Encoded, Event, EventLog as _, FileKind,
    FrameRate, Homes, Metadata, NodeId, Object, Offset, Outcome, OwnerHash, OwnerKey, Plan,
    Planned, PlaybackEvent, Processing, Progress, Quality, Rendition, Reply, RequestId, Segment,
    StoreError, Timestamp, Timing, Upload, UploadId, Version, VersionNumber, Video, VideoFormat,
    VideoId, api::ClusterStatus,
};

pub const TALK: VideoId = VideoId::from_bytes([1; 16]);
pub const NEW: VideoId = VideoId::from_bytes([2; 16]);
pub const UNKNOWN: VideoId = VideoId::from_bytes([3; 16]);
pub const SEGMENTS: u32 = 3;
pub const LARGEST_FILE: u64 = 2_500;
/// The uploader of the talk has it. Nobody has one for the new video.
pub const KEY: OwnerKey = OwnerKey::from_bytes([9; 16]);
pub const SESSION: &str = "0123456789abcdef0123456789abcdef";
/// Has every chunk.
pub const NODE: NodeId = NodeId::new(2);

/// One video that can be streamed, and one that nobody has processed yet. The chunk of the last
/// segment is lost.
struct Library;

fn lost() -> ChunkId {
    ChunkId::of(b"lost")
}

/// The file of every video.
pub fn original() -> Object {
    Object::new(4, 4, vec![ChunkId::of(b"original")]).unwrap()
}

fn processing() -> Processing {
    let number = |number| NonZeroU32::new(number).unwrap();
    let small = Quality::new(360);
    let chunk = ChunkId::of(b"chunk");
    let segment = |chunk| Segment {
        chunk,
        size: 1,
        duration_micros: 6_000_000,
    };
    let mut segments = vec![segment(chunk); SEGMENTS as usize];
    segments[SEGMENTS as usize - 1] = segment(lost());
    let encoded = |codec: &str| Encoded {
        init: chunk,
        codec: codec.into(),
        segments: segments.clone(),
    };
    let rendition = Rendition {
        width: 640,
        height: 360,
        max_bitrate: 700_000,
    };
    let version = Version {
        qualities: BTreeSet::from([small]),
        has_sound: true,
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
                sound_bitrate: Some(128_000),
            },
            sound: Some(encoded("mp4a.40.2")),
            parts: BTreeMap::from([(small, BTreeMap::from([(0, encoded("avc1.4d401e"))]))]),
            versions: BTreeMap::from([(VersionNumber::new(1), version)]),
        }),
        failed: BTreeMap::new(),
    }
}

impl Metadata for Library {
    /// Forgets every change at once.
    fn propose(&self, _: RequestId, change: Change) -> Reply<'_, Outcome> {
        Box::pin(async move {
            match change {
                Change::DeleteVideo { video_id } => Ok(Outcome::VideoDeleted(video_id)),
                Change::StartProcessing { .. } => Ok(Outcome::ProcessingStarted),
                Change::OpenUpload | Change::CommitVideo { .. } | Change::SetHot { .. } => {
                    Err(StoreError::Unavailable("nothing is saved here".into()))
                }
            }
        })
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        Box::pin(async move {
            let video = Video {
                id,
                title: "talk".into(),
                name: "talk.mp4".into(),
                media_type: "video/mp4".into(),
                kind: FileKind::Video(VideoFormat::Mp4),
                created_at: Timestamp::from_millis(0),
                original: original(),
                owner: (id == TALK).then(|| OwnerHash::of(&KEY)),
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
        Box::pin(async move {
            if id == lost() {
                return Err(StoreError::NotFound(id));
            }
            Ok(ChunkCopy {
                node: NODE,
                data: "data".into(),
            })
        })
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

pub struct Answer {
    pub status: u16,
    head: String,
    pub body: String,
}

impl Answer {
    pub fn header(&self, name: &str) -> Option<&str> {
        let mut lines = self.head.lines().filter_map(|line| line.split_once(": "));
        lines.find_map(|(key, value)| (key == name).then_some(value))
    }

    #[track_caller]
    pub fn assert_refused(&self, expected: u16, reason: &str) {
        let Self { status, body, .. } = self;
        assert_eq!(*status, expected, "{body}");
        assert!(body.starts_with(r#"{"error":""#), "{body}");
        assert!(body.contains(reason), "{body}");
    }
}

pub fn new_log() -> Arc<MemoryLog> {
    Arc::new(MemoryLog::new(Env::real(), Faults::default()))
}

/// What the log has stored, in order as long as it is all about one video.
pub async fn stored(log: &MemoryLog) -> Vec<PlaybackEvent> {
    let topic = PlaybackEvent::TOPIC;
    let mut events = Vec::new();
    for partition in log.partitions(topic).await.unwrap() {
        let read = log.read(topic, partition, Offset::default());
        // It would wait for the first event of an empty partition.
        let records = read.now_or_never().map(Result::unwrap);
        let records = records.into_iter().flatten();
        events.extend(records.map(|record| PlaybackEvent::from_bytes(&record.event).unwrap()));
    }
    events
}

/// Sends one request to a new gateway without an event log.
pub async fn send(request: String) -> Answer {
    send_to(|_| {}, request).await
}

/// Sends one request to a new gateway that has this event log.
pub async fn send_with(log: &Arc<MemoryLog>, request: String) -> Answer {
    send_to(|services| services.events = Some(log.clone()), request).await
}

/// Sends one request to a new gateway that has these services as well.
pub async fn send_to(add: impl FnOnce(&mut Services), request: String) -> Answer {
    exchange(routers(add).public, request).await
}

pub async fn send_to_admin(add: impl FnOnce(&mut Services), request: String) -> Answer {
    exchange(routers(add).admin, request).await
}

pub fn routers(add: impl FnOnce(&mut Services)) -> Routers {
    let env = Env::real();
    let library = Arc::new(Library);
    let mut services = Services {
        chunks: library.clone(),
        metadata: library.clone(),
        cluster: library,
        map: Arc::new(KnownMap::new(env.clone())),
        events: None,
        analytics: None,
    };
    add(&mut services);
    let sizes = Sizes {
        part: 1_000,
        largest_file: LARGEST_FILE,
    };
    video_gateway::routers(env, services, WebPage::default(), sizes)
}

pub async fn exchange(router: Router, request: String) -> Answer {
    let (connections, accepted) = mpsc::channel(1);
    let (mut stream, server) = duplex(64 * 1024);
    connections.send(server).await.unwrap();
    let serving = tokio::spawn(async { axum::serve(Connections(accepted), router).await });
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    serving.abort();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    Answer {
        status: head.split(' ').nth(1).unwrap().parse().unwrap(),
        head: head.to_owned(),
        body: body.to_owned(),
    }
}
