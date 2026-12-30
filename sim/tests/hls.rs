//! Processed videos, as a gateway serves them. No worker runs here: each test reports what one
//! would have made.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroU32,
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::{HeaderMap, Method, Request, StatusCode, client::conn::http1};
use hyper_util::rt::TokioIo;
use video_env::{Connection, Env, Listener, sim::SimDisk};
use video_gateway::{Services, Sizes, WebPage};
use video_meta::{State, apply};
use video_rpc::KnownMap;
use video_types::{
    Change, ChunkCopy, ChunkId, Chunks, Cluster, Command, Encoded, Entry, FileKind, FrameRate,
    Homes, HotList, Job, JobOutput, LeaseToken, LogPosition, Metadata, News, NodeId, Object,
    Outcome, Plan, Processing, Quality, Rendition, Reply, RequestId, RequeueReason, Segment,
    StoreError, Task, Timing, ToolVersion, Upload, UploadId, VersionNumber, Video, VideoFormat,
    VideoId, WorkerId,
    api::{ClusterStatus, Failure, ProcessingState, PublishedVersion, VideoDetails},
};

const SMALL: Quality = Quality::new(360);
const LARGE: Quality = Quality::new(720);
const SEGMENTS_PER_PART: u32 = 5;
const LENGTH: Duration = Duration::from_secs(60);
const FOR_GOOD: &str = "public, max-age=31536000, immutable";
const KEY: &str = "0123456789abcdef0123456789abcdef";
const PORT: u16 = 80;
const ADMIN_PORT: u16 = 8090;

/// The metadata and the chunks of a whole cluster.
struct Library {
    env: Env,
    state: Mutex<State>,
    entries: AtomicU64,
    chunks: Mutex<BTreeMap<ChunkId, Bytes>>,
    /// As if no node could say anything about the processing of videos, or change it.
    cannot_answer: AtomicBool,
    /// What the gateway has heard from the leader.
    heard: Arc<KnownMap>,
    /// How many homes the gateway took each chunk to have.
    asked: Mutex<Vec<Homes>>,
}

/// Two parts of 30 seconds in two sizes, and the sound.
fn plan() -> Plan {
    let number = |number| NonZeroU32::new(number).unwrap();
    let rendition = |width, height| Rendition {
        width,
        height,
        max_bitrate: 1_000_000,
    };
    Plan {
        timing: Timing {
            origin_micros: 0,
            frame_rate: FrameRate::Fps30,
            frames_per_keyframe: number(60),
            keyframes_per_segment: number(3),
        },
        frames: number(1_800),
        segments_per_part: number(SEGMENTS_PER_PART),
        renditions: BTreeMap::from([(SMALL, rendition(640, 360)), (LARGE, rendition(1_280, 720))]),
        sound_bitrate: Some(128_000),
    }
}

fn init_of(track: &str) -> Bytes {
    format!("{track} init").into()
}

fn segment_of(track: &str, number: u32) -> Bytes {
    format!("{track} {number} ").repeat(1_000).into()
}

fn is_first(task: &Task) -> bool {
    matches!(task, Task::Probe)
}

fn is_sound(task: &Task) -> bool {
    matches!(task, Task::Sound { .. })
}

fn is_small(task: &Task) -> bool {
    matches!(task, Task::Part { quality, .. } if *quality == SMALL)
}

fn is_large(task: &Task) -> bool {
    matches!(task, Task::Part { quality, .. } if *quality == LARGE)
}

impl Library {
    fn new() -> Self {
        let env = Env::simulated(1, SimDisk::new());
        Self {
            heard: Arc::new(KnownMap::new(env.clone())),
            asked: Mutex::default(),
            env,
            state: Mutex::default(),
            entries: AtomicU64::default(),
            chunks: Mutex::default(),
            cannot_answer: AtomicBool::default(),
        }
    }

    fn write(&self, request_id: RequestId, command: Command) -> Outcome {
        let number = self.entries.fetch_add(1, Ordering::Relaxed) + 1;
        let entry = Entry {
            request_id,
            proposed_at: self.env.clock.now(),
            command,
        };
        let mut state = self.state.lock().unwrap();
        apply(&mut state, LogPosition::new(number), entry)
    }

    fn write_new(&self, command: Command) -> Outcome {
        self.write(RequestId::from_bytes(self.env.random_bytes()), command)
    }

    fn store(&self, data: Bytes) -> ChunkId {
        let id = ChunkId::of(&data);
        self.chunks.lock().unwrap().insert(id, data);
        id
    }

    fn upload(&self, original: &'static str, has_first_job: bool) -> VideoId {
        let upload_id = UploadId::from_bytes(self.env.random_bytes());
        let video_id = VideoId::from_bytes(self.env.random_bytes());
        self.write_new(Command::OpenUpload {
            upload_id,
            deadline: self.env.clock.now().saturating_add(LENGTH),
        });
        let chunk = self.store(original.into());
        let object = Object::new(original.len() as u64, 1_000, vec![chunk]).unwrap();
        let committed = self.write_new(Command::CommitVideo {
            upload_id,
            video_id,
            title: original.into(),
            name: "talk.mp4".into(),
            media_type: "video/mp4".into(),
            kind: FileKind::Video(VideoFormat::Mp4),
            first_job: has_first_job
                .then(|| Job::new(object.id(), ToolVersion::current(), Task::Probe)),
            object,
            owner: None,
        });
        assert_eq!(committed, Outcome::VideoCommitted(video_id));
        video_id
    }

    /// The waiting jobs of one kind, each with a new lease.
    fn lease(&self, is_meant: fn(&Task) -> bool) -> Vec<(Job, LeaseToken)> {
        let jobs: Vec<_> = {
            let state = self.state.lock().unwrap();
            let jobs = state.jobs().map(|queued| queued.job.clone());
            jobs.filter(|job| is_meant(&job.task)).collect()
        };
        let lease = |job: Job| {
            let granted = self.write_new(Command::GrantLease {
                job_id: job.id,
                worker: WorkerId::from_bytes([1; 16]),
                deadline: self.env.clock.now().saturating_add(LENGTH),
            });
            let Outcome::LeaseGranted(token) = granted else {
                panic!("{granted:?}");
            };
            (job, token)
        };
        jobs.into_iter().map(lease).collect()
    }

    fn finish(&self, is_meant: fn(&Task) -> bool) {
        let jobs = self.lease(is_meant);
        assert!(!jobs.is_empty());
        for (job, token) in jobs {
            let (output, next_jobs) = match &job.task {
                Task::Probe => (
                    JobOutput::Planned(plan()),
                    plan().jobs(job.original, &job.tool),
                ),
                Task::Sound { .. } => (self.encode("sound", 0..2 * SEGMENTS_PER_PART), vec![]),
                Task::Part { quality, part, .. } => {
                    let first = part.number * SEGMENTS_PER_PART;
                    let numbers = first..first + SEGMENTS_PER_PART;
                    (self.encode(&quality.to_string(), numbers), vec![])
                }
            };
            let completed = self.write_new(Command::CompleteJob {
                job_id: job.id,
                token,
                output,
                next_jobs,
            });
            assert_eq!(completed, Outcome::JobCompleted);
        }
    }

    fn encode(&self, track: &str, numbers: Range<u32>) -> JobOutput {
        let segments = numbers.map(|number| {
            let data = segment_of(track, number);
            Segment {
                size: data.len() as u32,
                chunk: self.store(data),
                duration_micros: 6_000_000,
            }
        });
        JobOutput::Encoded(Encoded {
            init: self.store(init_of(track)),
            codec: "avc1.4d401e".into(),
            segments: segments.collect(),
        })
    }

    fn refuse(&self, reason: &str) {
        for (job, token) in self.lease(is_first) {
            let completed = self.write_new(Command::CompleteJob {
                job_id: job.id,
                token,
                output: JobOutput::Refused(reason.into()),
                next_jobs: Vec::new(),
            });
            assert_eq!(completed, Outcome::JobCompleted);
        }
    }

    /// Until the jobs are given up.
    fn fail(&self, is_meant: fn(&Task) -> bool, reason: &str) {
        loop {
            let jobs = self.lease(is_meant);
            if jobs.is_empty() {
                return;
            }
            for (job, token) in jobs {
                self.write_new(Command::RequeueJob {
                    job_id: job.id,
                    token,
                    reason: RequeueReason::Failed(reason.into()),
                    not_before: self.env.clock.now(),
                });
            }
        }
    }
}

impl Metadata for Library {
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome> {
        let (command, unknown) = match change {
            Change::StartProcessing { video_id } => {
                let video = self.state.lock().unwrap().video(video_id);
                let original = video.map(|video| video.original.id());
                let start = |original| Command::StartProcessing {
                    original,
                    first_job: Job::new(original, ToolVersion::current(), Task::Probe),
                };
                (original.map(start), Outcome::NoSuchVideo)
            }
            Change::DeleteVideo { video_id } => (
                Some(Command::DeleteVideo { video_id }),
                Outcome::NoSuchVideo,
            ),
            Change::OpenUpload | Change::CommitVideo { .. } | Change::SetHot { .. } => {
                panic!("{change:?}")
            }
        };
        Box::pin(async move {
            if self.cannot_answer.load(Ordering::Relaxed) {
                return Err(StoreError::Unavailable("nobody answers".into()));
            }
            Ok(command.map_or(unknown, |command| self.write(request_id, command)))
        })
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        let video = self.state.lock().unwrap().video(id);
        Box::pin(async { Ok(video) })
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        let videos = self.state.lock().unwrap().videos();
        Box::pin(async { Ok(videos) })
    }

    fn processing(&self, id: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        Box::pin(async move {
            if self.cannot_answer.load(Ordering::Relaxed) {
                return Err(StoreError::Failed("nobody knows this request".into()));
            }
            Ok(self.state.lock().unwrap().processing(id))
        })
    }

    fn upload(&self, _: UploadId) -> Reply<'_, Option<Upload>> {
        Box::pin(async { Ok(None) })
    }
}

impl Chunks for Library {
    fn put(&self, _: ChunkId, data: Bytes) -> Reply<'_, ()> {
        self.store(data);
        Box::pin(async { Ok(()) })
    }

    fn get(&self, id: ChunkId, homes: Homes) -> Reply<'_, ChunkCopy> {
        self.asked.lock().unwrap().push(homes);
        let node = NodeId::new(1);
        let data = self.chunks.lock().unwrap().get(&id).cloned();
        let copy = data.map(|data| ChunkCopy { node, data });
        Box::pin(async move { copy.ok_or(StoreError::NotFound(id)) })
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

struct HttpListener(Box<dyn Listener>);

impl axum::serve::Listener for HttpListener {
    type Io = Connection;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Connection, SocketAddr) {
        self.0.accept().await.unwrap()
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

struct Viewer {
    env: Env,
    port: u16,
}

struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

impl Answer {
    fn header(&self, name: &str) -> &str {
        self.headers[name].to_str().unwrap()
    }

    #[track_caller]
    fn assert_refused(&self, status: u16) {
        assert_eq!(self.status, status, "{:?}", self.body);
        assert_eq!(self.header("cache-control"), "no-store");
        let failure: Failure = serde_json::from_slice(&self.body).unwrap();
        assert!(!failure.error.is_empty());
    }
}

impl Viewer {
    /// The same person at the admin port.
    fn admin(&self) -> Self {
        Self {
            env: self.env.clone(),
            port: ADMIN_PORT,
        }
    }

    async fn send(&self, method: Method, path: &str, key: Option<&str>) -> Answer {
        let connecting = self.env.network.connect("gateway", self.port);
        let connection = connecting.await.unwrap();
        let (mut sender, connection) = http1::handshake(TokioIo::new(connection)).await.unwrap();
        let connection = tokio::spawn(connection);
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "gateway");
        if let Some(key) = key {
            request = request.header("idempotency-key", key);
        }
        let request = request.body(Empty::<Bytes>::new()).unwrap();
        let (head, body) = sender.send_request(request).await.unwrap().into_parts();
        let body = body.collect().await.unwrap().to_bytes();
        connection.abort();
        Answer {
            status: head.status,
            headers: head.headers,
            body,
        }
    }

    async fn get(&self, path: &str) -> Answer {
        self.send(Method::GET, path, None).await
    }

    async fn process(&self, id: VideoId, key: Option<&str>) -> Answer {
        let path = format!("/v1/videos/{id}/process");
        self.admin().send(Method::POST, &path, key).await
    }

    async fn details(&self, id: VideoId) -> VideoDetails {
        let answer = self.get(&format!("/v1/videos/{id}")).await;
        assert_eq!(answer.status, StatusCode::OK);
        serde_json::from_slice(&answer.body).unwrap()
    }

    /// The state, the jobs that are done, all jobs, and what went wrong.
    async fn progress(&self, id: VideoId) -> (ProcessingState, u64, Option<u64>, Option<String>) {
        let status = self.details(id).await.processing.unwrap();
        (status.state, status.jobs_done, status.jobs, status.problem)
    }

    async fn newest_version(&self, id: VideoId) -> Option<PublishedVersion> {
        self.details(id).await.processing.unwrap().newest_version
    }

    async fn planned_qualities(&self, id: VideoId) -> BTreeSet<Quality> {
        let status = self.details(id).await.processing.unwrap();
        status.planned_qualities
    }
}

fn with_gateway<F: Future<Output = ()> + 'static>(
    test: impl FnOnce(Viewer, Arc<Library>) -> F + 'static,
) {
    let mut sim = video_sim::builder(1)
        .simulation_duration(LENGTH * 10)
        .build();
    let library = Arc::new(Library::new());
    let served = Arc::clone(&library);
    sim.host("gateway", move || {
        let library = Arc::clone(&served);
        async move {
            let env = library.env.clone();
            let listen = async |port| {
                let address = (Ipv4Addr::UNSPECIFIED, port).into();
                io::Result::Ok(HttpListener(env.network.listen(address).await?))
            };
            let (public, admin) = (listen(PORT).await?, listen(ADMIN_PORT).await?);
            let map = Arc::clone(&library.heard);
            let routers = video_gateway::routers(
                env.clone(),
                Services {
                    chunks: library.clone(),
                    metadata: library.clone(),
                    cluster: library,
                    map,
                    events: None,
                    analytics: None,
                },
                WebPage::default(),
                Sizes {
                    part: 1_000,
                    largest_file: u64::MAX,
                },
            );
            let public = axum::serve(public, routers.public).into_future();
            let admin = axum::serve(admin, routers.admin).into_future();
            tokio::try_join!(public, admin)?;
            Ok(())
        }
    });
    sim.client("viewer", async move {
        let env = Env::simulated(2, SimDisk::new());
        test(Viewer { env, port: PORT }, library).await;
        Ok(())
    });
    sim.run().unwrap();
}

fn version(number: u64, qualities: &[Quality], has_sound: bool) -> PublishedVersion {
    PublishedVersion {
        number: VersionNumber::new(number),
        qualities: qualities.iter().copied().collect(),
        has_sound,
    }
}

#[test]
fn every_size_of_a_processed_video_can_be_watched() {
    with_gateway(|viewer, library| async move {
        let video = library.upload("talk", true);
        for part in [is_first, is_sound, is_small, is_large] {
            library.finish(part);
        }
        for quality in [SMALL, LARGE] {
            let received = Mutex::new(BTreeMap::new());
            let gateways = "http://gateway:80".parse().unwrap();
            let note = |path: &str, data: &Bytes| {
                let (_, file) = path.split_once("/hls/2/").unwrap();
                let mut received = received.lock().unwrap();
                assert_eq!(received.insert(file.to_owned(), data.clone()), None);
            };
            let env = viewer.env.clone();
            let watched = video_cli::watch(env, gateways, video, Some(quality), note);
            let watched = watched.await.unwrap();
            assert_eq!(watched.qualities, BTreeSet::from([SMALL, LARGE]));
            assert!(watched.has_sound);
            assert_eq!((watched.length, watched.stalls), (LENGTH, vec![]));

            let mut expected = BTreeMap::new();
            for track in ["sound", &quality.to_string()] {
                expected.insert(format!("{track}/init-0.mp4"), init_of(track));
                for number in 0..2 * SEGMENTS_PER_PART {
                    let file = format!("{track}/{number}.m4s");
                    expected.insert(file, segment_of(track, number));
                }
            }
            assert!(received.into_inner().unwrap() == expected);
        }
    });
}

#[test]
fn only_what_never_changes_may_be_kept() {
    with_gateway(|viewer, library| async move {
        let video = library.upload("talk", true);
        for part in [is_first, is_sound, is_small] {
            library.finish(part);
        }
        let playlist = "application/vnd.apple.mpegurl";
        for (path, media_type, lifetime) in [
            ("master.m3u8", playlist, "no-store"),
            ("hls/1/360p.m3u8", playlist, FOR_GOOD),
            ("hls/1/sound.m3u8", playlist, FOR_GOOD),
            ("hls/1/360p/init-1.mp4", "video/mp4", FOR_GOOD),
            ("hls/1/360p/9.m4s", "video/mp4", FOR_GOOD),
            ("hls/1/sound/init-0.mp4", "audio/mp4", FOR_GOOD),
            ("hls/1/sound/9.m4s", "audio/mp4", FOR_GOOD),
        ] {
            let answer = viewer.get(&format!("/v1/videos/{video}/{path}")).await;
            assert_eq!(answer.status, StatusCode::OK, "{path}");
            assert_eq!(answer.header("content-type"), media_type, "{path}");
            assert_eq!(answer.header("cache-control"), lifetime, "{path}");
            assert_eq!(answer.header("x-content-type-options"), "nosniff");
            assert_eq!(
                answer.header("content-length"),
                answer.body.len().to_string()
            );
        }
    });
}

/// The gateway hears from the leader which videos are hot.
#[test]
fn the_segments_of_a_hot_video_are_read_from_five_homes() {
    with_gateway(|viewer, library| async move {
        let videos = ["talk", "song"].map(|original| library.upload(original, true));
        for part in [is_first, is_sound, is_small] {
            library.finish(part);
        }
        let [hot, other] = videos;
        let homes_for = async |video: VideoId| {
            library.asked.lock().unwrap().clear();
            for file in ["360p/init-0.mp4", "360p/3.m4s", "sound/0.m4s"] {
                let path = format!("/v1/videos/{video}/hls/1/{file}");
                assert_eq!(viewer.get(&path).await.status, StatusCode::OK, "{file}");
            }
            library.asked.lock().unwrap().clone()
        };
        let hear = |version, videos: &[VideoId]| {
            library.heard.hear(News {
                hot: HotList {
                    version: LogPosition::new(version),
                    videos: videos.iter().copied().collect(),
                },
                ..News::default()
            });
        };
        assert_eq!(homes_for(hot).await, [Homes::Three; 3]);
        hear(1, &[hot]);
        assert_eq!(homes_for(hot).await, [Homes::Five; 3]);
        assert_eq!(homes_for(other).await, [Homes::Three; 3]);
        hear(2, &[]);
        assert_eq!(homes_for(hot).await, [Homes::Three; 3]);
    });
}

#[test]
fn whatever_a_version_does_not_have_is_not_there() {
    with_gateway(|viewer, library| async move {
        let video = library.upload("talk", true);
        let master = format!("/v1/videos/{video}/master.m3u8");
        viewer.get(&master).await.assert_refused(404);
        library.finish(is_first);
        library.finish(is_sound);
        viewer.get(&master).await.assert_refused(404);
        library.finish(is_small);
        assert_eq!(viewer.get(&master).await.status, StatusCode::OK);

        for path in [
            "hls/0/360p.m3u8",
            "hls/2/360p.m3u8",
            "hls/1/720p.m3u8",
            "hls/1/360p",
            "hls/1/0360p.m3u8",
            "hls/1/360p/10.m4s",
            "hls/1/360p/init-2.mp4",
            "hls/1/360p/00.m4s",
            "hls/1/360p/0.mp4",
            "hls/1/720p/0.m4s",
            "hls/1/sound/init-1.mp4",
            "hls/2/sound/0.m4s",
        ] {
            let path = format!("/v1/videos/{video}/{path}");
            viewer.get(&path).await.assert_refused(404);
        }
        let path = format!("/v1/videos/{video}/hls/first/360p.m3u8");
        viewer.get(&path).await.assert_refused(400);

        let unknown = VideoId::from_bytes([9; 16]);
        for path in ["", "/master.m3u8", "/hls/1/360p.m3u8", "/hls/1/360p/0.m4s"] {
            let path = format!("/v1/videos/{unknown}{path}");
            viewer.get(&path).await.assert_refused(404);
        }

        let lost = ChunkId::of(&segment_of("360p", 3));
        library.chunks.lock().unwrap().remove(&lost);
        let path = format!("/v1/videos/{video}/hls/1/360p/3.m4s");
        viewer.get(&path).await.assert_refused(500);
    });
}

#[test]
fn a_video_tells_how_far_it_is() {
    with_gateway(|viewer, library| async move {
        use ProcessingState::{Done, Failed, Running};

        let video = library.upload("talk", true);
        assert_eq!(viewer.progress(video).await, (Running, 0, None, None));
        assert_eq!(viewer.planned_qualities(video).await, BTreeSet::new());
        library.finish(is_first);
        let both = BTreeSet::from([SMALL, LARGE]);
        assert_eq!(viewer.planned_qualities(video).await, both);
        library.finish(is_small);
        assert_eq!(viewer.progress(video).await, (Running, 2, Some(5), None));
        assert_eq!(viewer.newest_version(video).await, None);

        let reason = Some("no sound".to_owned());
        library.fail(is_sound, "no sound");
        let expected = (Running, 2, Some(5), reason.clone());
        assert_eq!(viewer.progress(video).await, expected);
        let first = version(1, &[SMALL], false);
        assert_eq!(viewer.newest_version(video).await, Some(first));
        assert_eq!(viewer.planned_qualities(video).await, both);

        library.finish(is_large);
        assert_eq!(viewer.progress(video).await, (Failed, 4, Some(5), reason));
        let second = version(2, &[SMALL, LARGE], false);
        assert_eq!(viewer.newest_version(video).await, Some(second));

        assert_eq!(
            viewer.process(video, None).await.status,
            StatusCode::ACCEPTED
        );
        assert_eq!(viewer.progress(video).await, (Running, 4, Some(5), None));
        library.finish(is_sound);
        assert_eq!(viewer.progress(video).await, (Done, 5, Some(5), None));
        let third = version(3, &[SMALL, LARGE], true);
        assert_eq!(viewer.newest_version(video).await, Some(third));
    });
}

#[test]
fn a_file_that_cannot_be_processed_says_why() {
    with_gateway(|viewer, library| async move {
        let text = library.upload("text", true);
        library.refuse("not a video");
        let reason = Some("not a video".to_owned());
        let expected = (ProcessingState::Refused, 0, None, reason);
        assert_eq!(viewer.progress(text).await, expected);
        assert_eq!(
            viewer.process(text, None).await.status,
            StatusCode::ACCEPTED
        );
        assert_eq!(viewer.progress(text).await, expected);

        let talk = library.upload("talk", true);
        library.fail(is_first, "no memory");
        let reason = Some("no memory".to_owned());
        let expected = (ProcessingState::Failed, 0, None, reason);
        assert_eq!(viewer.progress(talk).await, expected);
        assert_eq!(
            viewer.process(talk, None).await.status,
            StatusCode::ACCEPTED
        );
        let expected = (ProcessingState::Running, 0, None, None);
        assert_eq!(viewer.progress(talk).await, expected);
    });
}

#[test]
fn processing_starts_once_for_each_request() {
    with_gateway(|viewer, library| async move {
        let old = library.upload("old", false);
        let expected = (ProcessingState::NotStarted, 0, None, None);
        assert_eq!(viewer.progress(old).await, expected);
        for _ in 0..2 {
            let answer = viewer.process(old, Some(KEY)).await;
            assert_eq!(answer.status, StatusCode::ACCEPTED);
        }
        let expected = (ProcessingState::Running, 0, None, None);
        assert_eq!(viewer.progress(old).await, expected);
        assert_eq!(library.lease(is_first).len(), 1);

        let path = format!("/v1/videos/{old}");
        let reused = viewer.admin().send(Method::DELETE, &path, Some(KEY)).await;
        reused.assert_refused(422);
        viewer.process(old, Some("short")).await.assert_refused(400);
        let unknown = VideoId::from_bytes([9; 16]);
        viewer.process(unknown, None).await.assert_refused(404);
        let path = format!("/v1/videos/{old}/process");
        viewer.get(&path).await.assert_refused(405);
    });
}

#[test]
fn an_original_can_be_played_while_nobody_knows_how_far_the_video_is() {
    with_gateway(|viewer, library| async move {
        let video = library.upload("talk", false);
        library.cannot_answer.store(true, Ordering::Relaxed);
        assert_eq!(viewer.details(video).await.processing, None);
        let original = viewer.get(&format!("/v1/videos/{video}/original")).await;
        assert_eq!(original.body, "talk");
        viewer.process(video, None).await.assert_refused(503);
    });
}
