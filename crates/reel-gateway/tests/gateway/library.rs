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
    Change, ChunkCopy, ChunkId, Chunks, Cluster, Encoded, FrameRate, Homes, Metadata, NodeId,
    Object, Outcome, Plan, Planned, Processing, Progress, Quality, Rendition, Reply, RequestId,
    Segment, StoreError, Timestamp, Timing, Upload, UploadId, Version, VersionNumber, Video,
    VideoId, api::ClusterStatus,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex},
    sync::mpsc,
};

pub const TALK: VideoId = VideoId::from_bytes([1; 16]);
pub const NEW: VideoId = VideoId::from_bytes([2; 16]);
pub const UNKNOWN: VideoId = VideoId::from_bytes([3; 16]);
pub const SEGMENTS: u32 = 3;
/// Has every chunk.
pub const NODE: NodeId = NodeId::new(2);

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

    fn get(&self, _: ChunkId, _: Homes) -> Reply<'_, ChunkCopy> {
        Box::pin(async {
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

/// Sends one request to a new gateway.
pub async fn send(request: String) -> Answer {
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
    Answer {
        status: head.split(' ').nth(1).unwrap().parse().unwrap(),
        head: head.to_owned(),
        body: body.to_owned(),
    }
}
