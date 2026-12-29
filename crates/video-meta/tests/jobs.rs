//! Jobs, leases and published versions, as the metadata log changes them.

#![allow(
    clippy::panic,
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    sync::Arc,
    time::Duration,
};

use proptest::{prelude::*, sample::Index};
use video_meta::{JobState, LogEvent, State, apply};
use video_types::{
    AudioFormat, ChunkId, ClusterId, Command, Encoded, Entry, EventNumber, FileKind, FrameRate,
    Job, JobId, JobOutput, LONGEST_VIDEO, LeaseToken, LogPosition, MOST_JOBS, Object, ObjectId,
    Outcome, Plan, Planned, Processing, Progress, Quality, Rendition, RequestId, RequeueReason,
    Segment, Task, Timestamp, Timing, ToolVersion, UploadId, Version, VersionNumber, Video,
    VideoEvent, VideoFormat, VideoId, WorkerId,
};

const HOUR: Duration = Duration::from_secs(60 * 60);
const LEASE: Duration = Duration::from_secs(12 * 60 * 60);
const SMALL: Quality = Quality::new(360);
const LARGE: Quality = Quality::new(720);

fn older() -> ToolVersion {
    ToolVersion::new("older tools")
}

fn renewed(job: &Job, tool: &ToolVersion) -> Job {
    Job::new(job.original, tool.clone(), job.task.clone())
}

const VIDEO: FileKind = FileKind::Video(VideoFormat::Mp4);
/// The first bytes of an MP4 can also begin a song. Then the declared type decides.
const SONG: FileKind = FileKind::Audio(AudioFormat::M4a);

fn first_job(original: u8) -> Job {
    Job::new(file(original).id(), ToolVersion::current(), Task::Probe)
}

fn file(number: u8) -> Object {
    Object::new(1, 1, vec![ChunkId::of(&[number])]).unwrap()
}

fn plan(parts: u32, qualities: &[Quality], has_sound: bool) -> Plan {
    let number = |number| NonZeroU32::new(number).unwrap();
    let rendition = |quality: &Quality| {
        let short = u32::from(quality.short_side());
        let rendition = Rendition {
            width: short * 16 / 9,
            height: short,
            max_bitrate: 700_000,
        };
        (*quality, rendition)
    };
    Plan {
        timing: Timing {
            origin_micros: 0,
            frame_rate: FrameRate::Fps30,
            frames_per_keyframe: number(60),
            keyframes_per_segment: number(3),
        },
        frames: number(parts * 900),
        segments_per_part: number(5),
        renditions: qualities.iter().map(rendition).collect(),
        sound_bitrate: has_sound.then_some(128_000),
    }
}

/// Differs from every other result, so that a test can tell which one was kept.
fn encoded(job: JobId, token: LeaseToken) -> Encoded {
    let chunk = |name| ChunkId::of(format!("{name} of {job} by {token}").as_bytes());
    Encoded {
        init: chunk("init"),
        codec: "avc1.4d401e".into(),
        segments: vec![Segment {
            chunk: chunk("segment"),
            size: 1,
            duration_micros: 30_000_000,
        }],
    }
}

fn planned(processing: &Processing) -> &Planned {
    match &processing.progress {
        Progress::Planned(planned) => planned,
        other => panic!("{other:?}"),
    }
}

fn versions(processing: &Processing) -> Vec<Version> {
    planned(processing).versions.values().cloned().collect()
}

fn version(qualities: &[Quality], has_sound: bool) -> Version {
    Version {
        qualities: qualities.iter().copied().collect(),
        has_sound,
    }
}

/// Writes one entry after another, and keeps them.
#[derive(Default)]
struct Log {
    entries: Vec<Entry>,
    state: State,
    now: Timestamp,
}

impl Log {
    fn write(&mut self, command: Command) -> Outcome {
        let number = self.entries.len() as u128 + 1;
        let entry = Entry {
            request_id: RequestId::from_bytes(number.to_be_bytes()),
            proposed_at: self.now,
            command,
        };
        self.entries.push(entry.clone());
        let position = LogPosition::new(number as u64);
        let before = self.state.clone();
        let outcome = apply(&mut self.state, position, entry);
        if before.outbox().cluster().is_some() {
            assert_eq!(self.events_at(position), new_events(&before, &self.state));
        }
        outcome
    }

    fn keep_events(&mut self) {
        let marked = self.write(Command::MarkPublished {
            cluster: ClusterId::from_bytes([1; 16]),
            through: EventNumber::default(),
        });
        assert_eq!(marked, Outcome::EventsMarked);
    }

    fn events_at(&self, position: LogPosition) -> Vec<LogEvent> {
        let events = self.state.outbox().events();
        let events = events.filter(|event| event.number.position == position);
        events.map(|event| event.change).collect()
    }

    fn wait(&mut self, time: Duration) {
        self.now = self.now.saturating_add(time);
    }

    fn upload(&mut self, original: u8) -> VideoId {
        self.upload_with(original, VIDEO, Some(first_job(original)))
    }

    fn upload_with(&mut self, original: u8, kind: FileKind, first_job: Option<Job>) -> VideoId {
        let number = self.entries.len() as u128;
        let upload_id = UploadId::from_bytes(number.to_be_bytes());
        let video_id = VideoId::from_bytes(number.to_be_bytes());
        self.write(Command::OpenUpload {
            upload_id,
            deadline: self.now.saturating_add(HOUR),
        });
        let committed = self.write(Command::CommitVideo {
            upload_id,
            video_id,
            title: "Talk".into(),
            name: "talk.mp4".into(),
            media_type: "video/mp4".into(),
            kind,
            object: file(original),
            first_job,
            owner: None,
        });
        assert_eq!(committed, Outcome::VideoCommitted(video_id));
        video_id
    }

    fn delete(&mut self, video_id: VideoId) {
        let deleted = self.write(Command::DeleteVideo { video_id });
        assert_eq!(deleted, Outcome::VideoDeleted(video_id));
    }

    fn start(&mut self, original: u8) -> Outcome {
        self.write(Command::StartProcessing {
            original: file(original).id(),
            first_job: first_job(original),
        })
    }

    fn renew<'a>(&mut self, tool: &ToolVersion, jobs: impl IntoIterator<Item = &'a Job>) {
        let jobs = jobs.into_iter().map(|job| (job.id, renewed(job, tool).id));
        let outcome = self.write(Command::RenewJobs {
            tool: tool.clone(),
            jobs: jobs.collect(),
        });
        assert_eq!(outcome, Outcome::JobsRenewed);
    }

    fn renew_all(&mut self, tool: &ToolVersion) {
        let jobs: Vec<_> = self.state.jobs().map(|queued| queued.job.clone()).collect();
        self.renew(tool, &jobs);
    }

    fn try_grant(&mut self, job_id: JobId) -> Outcome {
        self.write(Command::GrantLease {
            job_id,
            worker: WorkerId::from_bytes([1; 16]),
            deadline: self.now.saturating_add(LEASE),
        })
    }

    fn grant(&mut self, job_id: JobId) -> LeaseToken {
        match self.try_grant(job_id) {
            Outcome::LeaseGranted(token) => token,
            other => panic!("{other:?}"),
        }
    }

    fn report(&mut self, job: &Job, token: LeaseToken, plan: &Plan) -> Outcome {
        let (output, next_jobs) = match job.task {
            Task::Probe => (
                JobOutput::Planned(plan.clone()),
                plan.jobs(job.original, &job.tool),
            ),
            Task::Sound { .. } | Task::Part { .. } => {
                (JobOutput::Encoded(encoded(job.id, token)), Vec::new())
            }
        };
        self.complete(job.id, token, output, next_jobs)
    }

    fn complete(
        &mut self,
        job_id: JobId,
        token: LeaseToken,
        output: JobOutput,
        next_jobs: Vec<Job>,
    ) -> Outcome {
        self.write(Command::CompleteJob {
            job_id,
            token,
            output,
            next_jobs,
        })
    }

    fn give_back(&mut self, job_id: JobId, token: LeaseToken, reason: RequeueReason) -> Outcome {
        self.write(Command::RequeueJob {
            job_id,
            token,
            reason,
            not_before: self.now,
        })
    }

    /// Uploads a file and carries out its first job.
    fn upload_and_plan(&mut self, plan: &Plan) -> VideoId {
        let video = self.upload(1);
        self.run(plan, |task| matches!(task, Task::Probe));
        video
    }

    /// Carries out all of the jobs that are chosen, as long as there are any.
    fn run(&mut self, plan: &Plan, is_chosen: impl Fn(&Task) -> bool) {
        while let Some(job) = self.find_job(&is_chosen) {
            for lease in self.leases(job.id) {
                self.give_back(job.id, lease, RequeueReason::Stopped);
            }
            let token = self.grant(job.id);
            assert_eq!(self.report(&job, token, plan), Outcome::JobCompleted);
        }
    }

    fn fail_for_good(&mut self, job_id: JobId, reason: &str) {
        for attempt in 1..=4 {
            let token = self.grant(job_id);
            let failed = RequeueReason::Failed(format!("{reason} {attempt}"));
            let outcome = self.give_back(job_id, token, failed);
            let expected = match attempt {
                4 => Outcome::JobFailed,
                _ => Outcome::JobRequeued,
            };
            assert_eq!(outcome, expected);
        }
    }

    fn find_job(&self, is_chosen: impl Fn(&Task) -> bool) -> Option<Job> {
        let mut jobs = self.state.jobs().map(|queued| &queued.job);
        jobs.find(|job| is_chosen(&job.task)).cloned()
    }

    fn job(&self, is_chosen: impl Fn(&Task) -> bool) -> Job {
        self.find_job(is_chosen).unwrap()
    }

    fn sound(&self) -> Job {
        self.job(|task| matches!(task, Task::Sound { .. }))
    }

    fn leases(&self, job_id: JobId) -> Vec<LeaseToken> {
        let mut jobs = self.state.jobs();
        let leases = jobs.find(|queued| queued.job.id == job_id);
        let leases = leases.into_iter().flat_map(|queued| queued.state.leases());
        leases.map(|lease| lease.token).collect()
    }

    fn record(&self, video: VideoId) -> Arc<Processing> {
        self.state.processing(video).unwrap()
    }

    fn replay(entries: &[Entry]) -> State {
        let mut state = State::default();
        continue_with(&mut state, entries, 0);
        state
    }
}

fn continue_with(state: &mut State, entries: &[Entry], from: usize) {
    for (index, entry) in entries.iter().enumerate().skip(from) {
        apply(state, LogPosition::new(index as u64 + 1), entry.clone());
    }
}

/// Works out from what an entry has changed which events it must have made.
fn new_events(before: &State, after: &State) -> Vec<LogEvent> {
    let mut events = Vec::new();
    for video in after.videos() {
        let (id, original) = (video.id, video.original.id());
        if before.video(id).is_none() {
            events.push(VideoEvent::Saved {
                video: id,
                original,
            });
        }
    }
    let gone = before.videos().into_iter().map(|video| video.id);
    let gone = gone.filter(|id| after.video(*id).is_none());
    events.extend(gone.map(|video| VideoEvent::Deleted { video }));

    let originals: BTreeSet<_> = after
        .videos()
        .iter()
        .map(|video| video.original.id())
        .collect();
    for original in originals {
        let known = |state: &State| {
            let video = state.oldest_video_of(original);
            let record = video.and_then(|video| state.processing(video.id));
            let (mut failed, mut versions) = (BTreeSet::new(), BTreeSet::new());
            if let Some(record) = record {
                failed.extend(record.failed.keys().copied().map(Some));
                match &record.progress {
                    Progress::Unplanned => {}
                    Progress::Refused(_) => drop(failed.insert(None)),
                    Progress::Planned(planned) => versions.extend(planned.versions.keys().copied()),
                }
            }
            (failed, versions)
        };
        let ((failed_before, versions_before), (failed, versions)) = (known(before), known(after));
        let failed = failed.difference(&failed_before);
        events.extend(failed.map(|_| VideoEvent::ProcessingFailed { original }));
        let versions = versions.difference(&versions_before).copied();
        events.extend(versions.map(|version| VideoEvent::VersionPublished { original, version }));
    }
    events.into_iter().map(LogEvent::from).collect()
}

fn is_part_of(quality: Quality) -> impl Fn(&Task) -> bool {
    move |task| matches!(task, Task::Part { quality: of, .. } if *of == quality)
}

#[derive(Debug, Clone)]
enum Move {
    Upload {
        original: u8,
        has_first_job: bool,
    },
    /// A song with the same bytes.
    UploadSong {
        original: u8,
    },
    Delete(Index),
    Start {
        original: u8,
    },
    Grant(Index),
    /// A result for any lease that there ever was.
    Report(Index),
    /// A result for the newest lease. Otherwise few videos would get far.
    ReportNewest,
    /// A result with the token of another job.
    Mix(Index, Index),
    GiveBack(Index, RequeueReason),
    /// Every attempt at a job fails.
    FailForGood(Index),
    /// Names every job of the original that there ever was, whether it waits or not.
    Renew {
        original: u8,
        is_way_back: bool,
    },
    Wait {
        hours: u32,
    },
}

fn moves() -> impl Strategy<Value = Vec<Move>> {
    let index = any::<Index>;
    let reason = prop_oneof![
        Just(RequeueReason::Failed("it broke".into())),
        Just(RequeueReason::Lost),
        Just(RequeueReason::Stopped),
    ];
    let one = prop_oneof![
        2 => (0..3_u8, prop::bool::weighted(0.8))
            .prop_map(|(original, has_first_job)| Move::Upload { original, has_first_job }),
        1 => (0..4_u8).prop_map(|original| Move::UploadSong { original }),
        1 => index().prop_map(Move::Delete),
        1 => (0..4_u8).prop_map(|original| Move::Start { original }),
        12 => index().prop_map(Move::Grant),
        4 => index().prop_map(Move::Report),
        10 => Just(Move::ReportNewest),
        1 => (index(), index()).prop_map(|(job, token)| Move::Mix(job, token)),
        3 => (index(), reason).prop_map(|(lease, reason)| Move::GiveBack(lease, reason)),
        1 => index().prop_map(Move::FailForGood),
        2 => (0..3_u8, any::<bool>())
            .prop_map(|(original, is_way_back)| Move::Renew { original, is_way_back }),
        1 => (0..14_u32).prop_map(|hours| Move::Wait { hours }),
    ];
    prop::collection::vec(one, 0..150)
}

/// What the rules say about leases, worked out from the outcomes alone.
#[derive(Default)]
struct Leases {
    ever: Vec<(Job, LeaseToken)>,
    live: BTreeMap<LeaseToken, (JobId, Timestamp)>,
}

impl Leases {
    fn granted(&mut self, job: Job, token: LeaseToken, now: Timestamp) {
        let is_new = self.ever.iter().all(|(_, earlier)| *earlier < token);
        assert!(is_new, "token {token} was given out before");
        let deadline = now.saturating_add(LEASE);
        assert!(self.of(job.id) < 2, "a third lease");
        self.live.insert(token, (job.id, deadline));
        self.ever.push((job, token));
    }

    fn of(&self, job: JobId) -> usize {
        self.live.values().filter(|(id, _)| *id == job).count()
    }

    fn holds(&self, job: JobId, token: LeaseToken) -> bool {
        self.live.get(&token).is_some_and(|(id, _)| *id == job)
    }

    fn may_report(&self, job: JobId, token: LeaseToken, now: Timestamp) -> bool {
        self.holds(job, token) && self.live[&token].1 > now
    }

    fn end_all(&mut self, is_over: impl Fn(JobId) -> bool) {
        self.live.retain(|_, (job, _)| !is_over(*job));
    }
}

struct Game {
    log: Log,
    leases: Leases,
    plans: BTreeMap<ObjectId, Plan>,
}

impl Game {
    fn new(shapes: [(u32, bool, bool); 4]) -> Self {
        let plans = (0..)
            .zip(shapes)
            .map(|(original, (parts, has_two, has_sound))| {
                let qualities: &[_] = if has_two { &[SMALL, LARGE] } else { &[SMALL] };
                (file(original).id(), plan(parts, qualities, has_sound))
            });
        let mut log = Log::default();
        log.keep_events();
        Self {
            log,
            leases: Leases::default(),
            plans: plans.collect(),
        }
    }

    /// Without the songs.
    fn videos(&self) -> Vec<Arc<Video>> {
        let files = self.log.state.videos().into_iter();
        files.filter(|file| file.kind == VIDEO).collect()
    }

    fn queue(&self) -> Vec<Job> {
        let jobs = self.log.state.jobs();
        jobs.map(|queued| queued.job.clone()).collect()
    }

    fn grant(&mut self, job: &Job) -> Option<LeaseToken> {
        let had = self.leases.of(job.id);
        match self.log.try_grant(job.id) {
            Outcome::LeaseGranted(token) => {
                self.leases.granted(job.clone(), token, self.log.now);
                Some(token)
            }
            Outcome::LeaseRefused => {
                assert_eq!(had, 2);
                None
            }
            other => panic!("{other:?}"),
        }
    }

    fn report(&mut self, job: &Job, token: LeaseToken) {
        let may_report = self.leases.may_report(job.id, token, self.log.now);
        let plan = self.plans[&job.original].clone();
        let expected = if may_report {
            self.leases.end_all(|id| id == job.id);
            Outcome::JobCompleted
        } else {
            Outcome::LeaseOver
        };
        assert_eq!(self.log.report(job, token, &plan), expected);
    }

    fn give_back(&mut self, job: &Job, token: LeaseToken, reason: RequeueReason) {
        let held = self.leases.holds(job.id, token);
        let outcome = self.log.give_back(job.id, token, reason);
        if held {
            self.leases.live.remove(&token);
            assert!(matches!(outcome, Outcome::JobRequeued | Outcome::JobFailed));
        } else {
            assert_eq!(outcome, Outcome::LeaseOver);
        }
    }

    fn play(&mut self, next: Move) {
        match next {
            Move::Upload {
                original,
                has_first_job,
            } => {
                let first_job = has_first_job.then(|| first_job(original));
                self.log.upload_with(original, VIDEO, first_job);
            }
            Move::UploadSong { original } => {
                self.log.upload_with(original, SONG, None);
            }
            Move::Delete(index) => {
                let videos = self.log.state.videos();
                if !videos.is_empty() {
                    self.log.delete(index.get(&videos).id);
                    let left: BTreeSet<_> = self.queue().iter().map(|job| job.id).collect();
                    self.leases.end_all(|job| !left.contains(&job));
                }
            }
            Move::Start { original } => {
                let id = file(original).id();
                let expected = if self.videos().iter().any(|video| video.original.id() == id) {
                    Outcome::ProcessingStarted
                } else {
                    Outcome::NoSuchVideo
                };
                assert_eq!(self.log.start(original), expected);
            }
            Move::Grant(index) => {
                let queue = self.queue();
                if !queue.is_empty() {
                    self.grant(index.get(&queue));
                }
            }
            Move::Report(index) => {
                if !self.leases.ever.is_empty() {
                    let (job, token) = index.get(&self.leases.ever).clone();
                    self.report(&job, token);
                }
            }
            Move::ReportNewest => {
                if let Some((job, token)) = self.leases.ever.last().cloned() {
                    self.report(&job, token);
                }
            }
            Move::Mix(job, token) => {
                if !self.leases.ever.is_empty() {
                    let job = job.get(&self.leases.ever).0.clone();
                    let token = token.get(&self.leases.ever).1;
                    self.report(&job, token);
                }
            }
            Move::GiveBack(index, reason) => {
                if !self.leases.ever.is_empty() {
                    let (job, token) = index.get(&self.leases.ever).clone();
                    self.give_back(&job, token, reason);
                }
            }
            Move::FailForGood(index) => {
                let queue = self.queue();
                if queue.is_empty() {
                    return;
                }
                let job = index.get(&queue).clone();
                while self.queue().contains(&job) {
                    self.grant(&job);
                    for token in self.log.leases(job.id) {
                        self.give_back(&job, token, RequeueReason::Failed("no".into()));
                    }
                }
            }
            Move::Renew {
                original,
                is_way_back,
            } => {
                let tool = if is_way_back {
                    older()
                } else {
                    ToolVersion::current()
                };
                self.renew(file(original).id(), &tool);
            }
            Move::Wait { hours } => self.log.wait(HOUR * hours),
        }
    }

    fn renew(&mut self, original: ObjectId, tool: &ToolVersion) {
        let before: Vec<_> = self.log.state.jobs().cloned().collect();
        let known = self.leases.ever.iter().map(|(job, _)| job.clone());
        let known = known.chain(self.queue());
        let jobs: Vec<_> = known.filter(|job| job.original == original).collect();
        self.log.renew(tool, &jobs);
        let state = &self.log.state;
        assert_eq!(state.jobs().count(), before.len());
        for old in before {
            let is_leased = old.state.leases().next().is_some();
            if is_leased || old.job.original != original || old.job.tool == *tool {
                assert_eq!(state.job(old.job.id), Some(&old));
                continue;
            }
            let new = renewed(&old.job, tool);
            let queued = state.job(new.id).unwrap();
            assert_eq!(queued.job, new);
            assert_eq!((queued.since, queued.failures), (old.since, 0));
        }
    }

    /// `before` is the state before the last entries.
    fn check(&self, before: &State) {
        let state = &self.log.state;
        let mut songs = state.videos().into_iter().filter(|file| file.kind == SONG);
        assert!(songs.all(|song| state.processing(song.id).is_none()));
        let videos = self.videos();
        let used: BTreeSet<_> = videos.iter().map(|video| video.original.id()).collect();
        for queued in state.jobs() {
            assert!(used.contains(&queued.job.original), "a job without a video");
            let leases = queued.state.leases().map(|lease| lease.token);
            let live = self.leases.live.iter();
            let live = live.filter(|(_, (job, _))| *job == queued.job.id);
            assert!(leases.eq(live.map(|(token, _)| *token)));
        }
        let records = videos.iter().filter_map(|video| state.processing(video.id));
        let records = records.map(|record| Arc::as_ptr(&record));
        let shared = records.collect::<BTreeSet<_>>().len();
        assert_eq!(state.all_processing().len(), shared);
        for video in &videos {
            let Some(record) = state.processing(video.id) else {
                continue;
            };
            self.check_record(video.original.id(), &record);
            if let Some(before) = before.processing(video.id) {
                check_history(&before, &record);
            }
        }
    }

    /// Every job of the plan is either in the queue, done or given up, and whatever can be played is
    /// published.
    fn check_record(&self, original: ObjectId, record: &Processing) {
        let queued: BTreeSet<_> = self.queue().iter().map(|job| job.id).collect();
        let versions =
            |job: &Job| [ToolVersion::current(), older()].map(|tool| renewed(job, &tool).id);
        let is_queued = |job: &Job| versions(job).iter().any(|id| queued.contains(id));
        let count = |job: &Job, is_done| {
            let ids = versions(job);
            let queued = ids.iter().filter(|id| queued.contains(id)).count();
            let failed = ids
                .iter()
                .filter(|id| record.failed.contains_key(id))
                .count();
            queued + failed + usize::from(is_done)
        };
        let first = Job::new(original, ToolVersion::current(), Task::Probe);
        let is_planned = !matches!(record.progress, Progress::Unplanned);
        assert_eq!(count(&first, is_planned), 1);
        if !is_planned {
            return;
        }
        let planned = planned(record);
        let mut missing = BTreeSet::new();
        let mut waits_for_sound = false;
        for job in planned.plan.jobs(original, &first.tool) {
            let is_done = match &job.task {
                Task::Probe => panic!("only the first job is a probe"),
                Task::Sound { .. } => {
                    waits_for_sound = is_queued(&job);
                    planned.sound.is_some()
                }
                Task::Part { quality, part, .. } => {
                    let parts = planned.parts.get(quality);
                    let is_done = parts.is_some_and(|parts| parts.contains_key(&part.number));
                    if !is_done {
                        missing.insert(*quality);
                    }
                    is_done
                }
            };
            assert_eq!(count(&job, is_done), 1, "{job:?}");
        }
        let all = planned.plan.renditions.keys().copied();
        let complete: BTreeSet<_> = all.filter(|quality| !missing.contains(quality)).collect();
        for version in planned.versions.values() {
            assert!(!version.qualities.is_empty());
            assert!(version.qualities.is_subset(&complete), "{version:?}");
            assert!(planned.sound.is_some() || !version.has_sound);
        }
        if !waits_for_sound && !complete.is_empty() {
            let newest = planned.versions.values().next_back().unwrap();
            assert_eq!(newest.qualities, complete);
            assert_eq!(newest.has_sound, planned.sound.is_some());
        }
    }
}

/// What was published stays as it was, and so does everything that it is made of.
fn check_history(before: &Processing, after: &Processing) {
    let old = match &before.progress {
        Progress::Unplanned => return,
        Progress::Refused(_) => {
            assert_eq!(before.progress, after.progress);
            return;
        }
        Progress::Planned(old) => old,
    };
    let new = planned(after);
    assert_eq!(old.plan, new.plan);
    for (number, version) in &old.versions {
        assert_eq!(new.versions.get(number), Some(version));
    }
    for (quality, parts) in &old.parts {
        for (number, part) in parts {
            assert_eq!(new.parts[quality].get(number), Some(part));
        }
    }
    if old.sound.is_some() {
        assert_eq!(new.sound, old.sound);
    }
    let mut failed = after.failed.values().map(|failed| &failed.job.task);
    let may_be_silent =
        new.plan.sound_bitrate.is_none() || failed.any(|task| matches!(task, Task::Sound { .. }));
    for version in new.versions.values().skip(old.versions.len()) {
        assert!(version.has_sound || may_be_silent, "{version:?}");
    }
}

proptest! {
    #[test]
    fn no_order_of_commands_breaks_a_rule(
        shapes in prop::array::uniform4((1..4_u32, any::<bool>(), any::<bool>())),
        moves in moves(),
        split in any::<Index>(),
    ) {
        let mut game = Game::new(shapes);
        for next in moves {
            let before = game.log.state.clone();
            game.play(next);
            game.check(&before);
        }

        let Log { entries, state, .. } = &game.log;
        let stored = serde_json::to_string(entries).unwrap();
        prop_assert_eq!(&Log::replay(&serde_json::from_str::<Vec<_>>(&stored).unwrap()), state);
        let split = split.index(entries.len() + 1);
        let snapshot = serde_json::to_vec(&Log::replay(&entries[..split])).unwrap();
        let mut restored = serde_json::from_slice::<State>(&snapshot).unwrap();
        continue_with(&mut restored, entries, split);
        prop_assert_eq!(&restored, state);

        for original in 0..3 {
            game.log.start(original);
        }
        while let Some(job) = game.queue().first().cloned() {
            for token in game.log.leases(job.id) {
                game.give_back(&job, token, RequeueReason::Stopped);
            }
            if let Some(token) = game.grant(&job) {
                game.report(&job, token);
            }
        }
        for video in game.videos() {
            let plan = &game.plans[&video.original.id()];
            let newest = versions(&game.log.record(video.id)).pop().unwrap();
            prop_assert!(newest.qualities.iter().eq(plan.renditions.keys()));
            prop_assert_eq!(newest.has_sound, plan.sound_bitrate.is_some());
        }
    }
}

#[test]
fn a_video_is_published_in_its_small_size_first() {
    let mut log = Log::default();
    let plan = plan(2, &[SMALL, LARGE], true);
    let video = log.upload_and_plan(&plan);
    log.run(&plan, is_part_of(SMALL));
    assert_eq!(versions(&log.record(video)), []);
    log.run(&plan, |task| matches!(task, Task::Sound { .. }));
    let first = version(&[SMALL], true);
    assert_eq!(versions(&log.record(video)), std::slice::from_ref(&first));
    log.run(&plan, is_part_of(LARGE));
    let second = version(&[SMALL, LARGE], true);
    assert_eq!(versions(&log.record(video)), [first, second]);
    let numbers: Vec<_> = planned(&log.record(video))
        .versions
        .keys()
        .copied()
        .collect();
    assert_eq!(numbers, [1, 2].map(VersionNumber::new));
    assert_eq!(log.state.jobs().count(), 0);
}

#[test]
fn a_video_whose_sound_fails_is_published_without_it_until_a_retry_makes_it() {
    let mut log = Log::default();
    let plan = plan(1, &[SMALL, LARGE], true);
    let video = log.upload_and_plan(&plan);
    log.run(&plan, is_part_of(SMALL));
    let sound = log.sound();
    log.fail_for_good(sound.id, "no codec");
    let silent = version(&[SMALL], false);
    let record = log.record(video);
    assert_eq!(versions(&record), std::slice::from_ref(&silent));
    assert_eq!(record.failed[&sound.id].reason, "no codec 4");

    assert_eq!(log.start(1), Outcome::ProcessingStarted);
    assert!(log.record(video).failed.is_empty());
    log.run(&plan, |_| true);
    let newest = versions(&log.record(video)).pop().unwrap();
    assert_eq!(newest, version(&[SMALL, LARGE], true));
    assert_eq!(versions(&log.record(video))[0], silent);
}

#[test]
fn a_job_that_is_given_up_can_make_two_events() {
    let mut log = Log::default();
    log.keep_events();
    let plan = plan(1, &[SMALL], true);
    log.upload_and_plan(&plan);
    log.run(&plan, is_part_of(SMALL));
    log.fail_for_good(log.sound().id, "no codec");
    let original = file(1).id();
    let version = VersionNumber::new(1);
    let expected = [
        VideoEvent::ProcessingFailed { original },
        VideoEvent::VersionPublished { original, version },
    ];
    let last = LogPosition::new(log.entries.len() as u64);
    assert_eq!(log.events_at(last), expected.map(LogEvent::from));
}

#[test]
fn a_size_with_a_part_that_failed_is_not_published() {
    let mut log = Log::default();
    let plan = plan(2, &[SMALL, LARGE], false);
    let video = log.upload_and_plan(&plan);
    let lost = log.job(is_part_of(SMALL));
    log.fail_for_good(lost.id, "damaged");
    log.run(&plan, |_| true);
    assert_eq!(versions(&log.record(video)), [version(&[LARGE], false)]);
}

#[test]
fn a_file_that_cannot_be_processed_is_not_tried_again() {
    let mut log = Log::default();
    let video = log.upload(1);
    let first = log.job(|_| true);
    let token = log.grant(first.id);
    let refused = JobOutput::Refused("no index".into());
    let outcome = log.complete(first.id, token, refused, Vec::new());
    assert_eq!(outcome, Outcome::JobCompleted);
    let progress = Progress::Refused("no index".into());
    assert_eq!(log.record(video).progress, progress);
    assert_eq!(log.start(1), Outcome::ProcessingStarted);
    assert_eq!(log.record(video).progress, progress);
    assert_eq!(log.state.jobs().count(), 0);
}

#[test]
fn the_first_of_two_results_wins() {
    let mut log = Log::default();
    let plan = plan(1, &[SMALL], true);
    let video = log.upload_and_plan(&plan);
    let sound = log.sound();
    let [slow, fast] = [(); 2].map(|()| log.grant(sound.id));
    assert_eq!(log.try_grant(sound.id), Outcome::LeaseRefused);
    assert_eq!(log.report(&sound, fast, &plan), Outcome::JobCompleted);
    assert_eq!(log.report(&sound, slow, &plan), Outcome::LeaseOver);
    let kept = planned(&log.record(video)).sound.clone();
    assert_eq!(kept, Some(encoded(sound.id, fast)));
}

#[test]
fn a_result_counts_only_before_the_deadline() {
    for (time, expected) in [
        (LEASE - Duration::from_millis(1), Outcome::JobCompleted),
        (LEASE, Outcome::LeaseOver),
    ] {
        let mut log = Log::default();
        log.upload(1);
        let first = log.job(|_| true);
        let token = log.grant(first.id);
        log.wait(time);
        let plan = plan(1, &[SMALL], false);
        assert_eq!(log.report(&first, token, &plan), expected);
        if expected == Outcome::LeaseOver {
            // Only this makes room for the next attempt.
            let lost = log.give_back(first.id, token, RequeueReason::Lost);
            assert_eq!(lost, Outcome::JobRequeued);
            let next = log.grant(first.id);
            assert_eq!(log.report(&first, next, &plan), Outcome::JobCompleted);
        }
    }
}

#[test]
fn a_lease_that_would_be_over_at_once_is_refused() {
    let mut log = Log::default();
    log.upload(1);
    let grant = Command::GrantLease {
        job_id: log.job(|_| true).id,
        worker: WorkerId::from_bytes([1; 16]),
        deadline: log.now,
    };
    assert_eq!(log.write(grant), Outcome::LeaseRefused);
}

#[test]
fn ten_lost_workers_end_a_job_but_stopped_ones_do_not() {
    let mut log = Log::default();
    let video = log.upload(1);
    let first = log.job(|_| true);
    for _ in 0..20 {
        let token = log.grant(first.id);
        let outcome = log.give_back(first.id, token, RequeueReason::Stopped);
        assert_eq!(outcome, Outcome::JobRequeued);
    }
    for lost in 1..=10 {
        let token = log.grant(first.id);
        let outcome = log.give_back(first.id, token, RequeueReason::Lost);
        let expected = match lost {
            10 => Outcome::JobFailed,
            _ => Outcome::JobRequeued,
        };
        assert_eq!(outcome, expected);
    }
    let reason = &log.record(video).failed[&first.id].reason;
    assert_eq!(reason, "10 workers were lost while they ran it");
}

#[test]
fn a_job_is_not_given_up_while_another_worker_runs_it() {
    let mut log = Log::default();
    log.upload(1);
    let first = log.job(|_| true);
    for _ in 0..3 {
        let token = log.grant(first.id);
        log.give_back(first.id, token, RequeueReason::Failed("no".into()));
    }
    let [slow, fast] = [(); 2].map(|()| log.grant(first.id));
    let failed = log.give_back(first.id, fast, RequeueReason::Failed("no".into()));
    assert_eq!(failed, Outcome::JobRequeued);
    let plan = plan(1, &[SMALL], false);
    assert_eq!(log.report(&first, slow, &plan), Outcome::JobCompleted);
}

/// The worst order for garbage collection: the chunks of the old result were swept in between.
#[test]
fn a_result_from_before_the_video_was_deleted_is_refused_after_it_returns() {
    let mut log = Log::default();
    let plan = plan(1, &[SMALL], true);
    log.upload(1);
    let first = log.job(|_| true);
    let old = log.grant(first.id);
    let video = log.state.videos()[0].id;
    log.delete(video);
    assert_eq!(log.state.all_processing(), []);
    assert_eq!(log.report(&first, old, &plan), Outcome::LeaseOver);

    log.upload(1);
    let again = log.job(|_| true);
    assert_eq!(again, first);
    let new = log.grant(again.id);
    assert_eq!(log.report(&first, old, &plan), Outcome::LeaseOver);
    assert_eq!(log.report(&first, new, &plan), Outcome::JobCompleted);
}

#[test]
fn videos_with_the_same_original_share_its_record() {
    let mut log = Log::default();
    let plan = plan(1, &[SMALL], true);
    let first = log.upload_and_plan(&plan);
    let second = log.upload(1);
    assert_eq!(log.record(first), log.record(second));
    log.delete(first);
    log.run(&plan, |_| true);
    assert_eq!(versions(&log.record(second)), [version(&[SMALL], true)]);
    log.delete(second);
    assert_eq!(log.state.all_processing(), []);
}

#[test]
fn a_song_with_the_bytes_of_a_video_does_not_keep_its_record() {
    let mut log = Log::default();
    let song = log.upload_with(1, SONG, None);
    let video = log.upload(1);
    let first = first_job(1);
    assert_eq!(log.state.processing(song), None);
    assert_eq!(log.state.oldest_video_of(first.original).unwrap().id, video);
    log.delete(video);
    assert_eq!(log.state.all_processing(), []);
    assert_eq!(log.state.jobs().count(), 0);
    assert_eq!(log.try_grant(first.id), Outcome::LeaseRefused);
    assert!(log.state.original(first.original).is_some());
}

#[test]
fn an_output_that_does_not_fit_is_refused_and_the_lease_goes_on() {
    let mut log = Log::default();
    let small = plan(1, &[SMALL], true);
    log.upload(1);
    let first = log.job(|_| true);
    let token = log.grant(first.id);
    let jobs = |plan: &Plan| plan.jobs(first.original, &first.tool);
    let too_few = jobs(&small)[1..].to_vec();
    for (output, next_jobs) in [
        (JobOutput::Encoded(encoded(first.id, token)), Vec::new()),
        (JobOutput::Planned(small.clone()), too_few),
        (JobOutput::Refused("no index".into()), jobs(&small)),
    ] {
        let outcome = log.complete(first.id, token, output, next_jobs);
        assert_eq!(outcome, Outcome::OutputRefused);
    }
    assert_eq!(log.report(&first, token, &small), Outcome::JobCompleted);

    let sound = log.sound();
    let token = log.grant(sound.id);
    let empty = Encoded {
        segments: Vec::new(),
        ..encoded(sound.id, token)
    };
    let nothing = log.complete(sound.id, token, JobOutput::Encoded(empty), Vec::new());
    assert_eq!(nothing, Outcome::OutputRefused);
    let refused = JobOutput::Refused("no index".into());
    let refused = log.complete(sound.id, token, refused, Vec::new());
    assert_eq!(refused, Outcome::OutputRefused);
    assert_eq!(log.report(&sound, token, &small), Outcome::JobCompleted);
}

/// A result with a part that the plan does not have, instead of one that it does.
#[test]
fn a_size_is_not_complete_just_because_the_number_of_parts_is_right() {
    let mut log = Log::default();
    let (small, long) = (plan(2, &[SMALL], false), plan(3, &[SMALL], false));
    let video = log.upload(1);
    let first = log.job(|_| true);
    let token = log.grant(first.id);
    let wrong = long.jobs(first.original, &first.tool)[1..].to_vec();
    log.complete(first.id, token, JobOutput::Planned(small.clone()), wrong);
    log.run(&small, |_| true);
    assert_eq!(planned(&log.record(video)).parts[&SMALL].len(), 2);
    assert_eq!(versions(&log.record(video)), []);
}

#[test]
fn a_video_of_12_hours_is_planned_and_a_longer_one_is_refused() {
    let parts = (LONGEST_VIDEO.as_secs() / 30) as u32;
    let longest = plan(parts, &[SMALL, LARGE], true);
    assert_eq!(longest.job_count(), MOST_JOBS);
    let mut longer = longest.clone();
    longer.frames = longer.frames.saturating_add(1);
    let years = plan(u32::MAX / 900, &[SMALL], false);

    let mut log = Log::default();
    log.upload(1);
    let first = log.job(|_| true);
    let token = log.grant(first.id);
    assert_eq!(log.report(&first, token, &longer), Outcome::OutputRefused);
    // Millions of jobs would not even fit into this test.
    let too_long = JobOutput::Planned(years);
    let too_long = log.complete(first.id, token, too_long, Vec::new());
    assert_eq!(too_long, Outcome::OutputRefused);
    assert_eq!(log.report(&first, token, &longest), Outcome::JobCompleted);
    assert_eq!(log.state.jobs().count() as u64, MOST_JOBS);

    // One message between metadata nodes has room for 32 entries and at most 64 MiB.
    let entry = serde_json::to_vec(log.entries.last().unwrap()).unwrap();
    assert!(entry.len() < 2 * 1024 * 1024, "{} bytes", entry.len());
}

#[test]
fn processing_starts_only_for_an_original_that_a_video_uses() {
    let mut log = Log::default();
    assert_eq!(log.start(1), Outcome::NoSuchVideo);
    log.upload_with(1, SONG, None);
    assert_eq!(log.start(1), Outcome::NoSuchVideo);
    let video = log.upload_with(1, VIDEO, None);
    assert_eq!(log.state.processing(video), None);
    assert_eq!(log.start(1), Outcome::ProcessingStarted);
    assert_eq!(log.start(1), Outcome::ProcessingStarted);
    assert_eq!(log.state.jobs().count(), 1);
    log.delete(video);
    assert_eq!(log.start(1), Outcome::NoSuchVideo);
}

#[test]
fn a_renewed_job_keeps_its_place_and_starts_afresh() {
    let mut log = Log::default();
    log.upload_and_plan(&plan(2, &[SMALL], true));
    let old = log.sound();
    let token = log.grant(old.id);
    log.write(Command::RequeueJob {
        job_id: old.id,
        token,
        reason: RequeueReason::Failed("it broke".into()),
        not_before: log.now.saturating_add(HOUR),
    });
    let place = log.state.job(old.id).unwrap().since;
    let last_change = log.state.last_video_change();
    log.wait(Duration::from_secs(1));

    log.renew(&older(), [&old]);
    let new = renewed(&old, &older());
    let queued = log.state.job(new.id).unwrap().clone();
    assert_eq!(queued.job, new);
    assert_eq!((queued.since, queued.failures), (place, 0));
    let at_once = JobState::Waiting {
        not_before: Timestamp::default(),
    };
    assert_eq!(queued.state, at_once);
    assert_eq!(log.state.job(old.id), None);
    assert_eq!(log.try_grant(old.id), Outcome::LeaseRefused);
    assert_eq!(log.state.last_video_change(), last_change);

    // The next leader does not know that the last one has written the same.
    let before: Vec<_> = log.state.jobs().cloned().collect();
    log.renew(&older(), [&old]);
    assert!(log.state.jobs().eq(&before));
}

#[test]
fn a_job_is_renewed_only_after_its_last_lease() {
    let mut log = Log::default();
    let plan = plan(1, &[SMALL], true);
    log.upload_and_plan(&plan);
    let sound = log.sound();
    let [first, second] = [(); 2].map(|()| log.grant(sound.id));
    let new = renewed(&sound, &older());
    for lease in [first, second] {
        log.renew(&older(), [&sound]);
        assert_eq!(log.state.job(new.id), None);
        log.give_back(sound.id, lease, RequeueReason::Lost);
    }
    log.renew(&older(), [&sound]);
    assert!(log.state.job(new.id).is_some());
    assert_eq!(log.report(&sound, second, &plan), Outcome::LeaseOver);
}

/// The jobs of its plan are for the same tools as the probe.
#[test]
fn a_probe_from_before_an_update_leads_to_jobs_that_can_be_renewed() {
    let mut log = Log::default();
    let plan = plan(2, &[SMALL, LARGE], true);
    let video = log.upload(1);
    let probe = log.job(|_| true);
    let token = log.grant(probe.id);
    log.renew_all(&older());
    assert_eq!(log.report(&probe, token, &plan), Outcome::JobCompleted);
    log.renew_all(&older());
    assert!(log.state.jobs().all(|queued| queued.job.tool == older()));
    assert_eq!(log.state.jobs().count() as u64, plan.job_count());
    log.run(&plan, |_| true);
    let newest = versions(&log.record(video)).pop().unwrap();
    assert_eq!(newest, version(&[SMALL, LARGE], true));
}

#[test]
fn a_job_that_gets_its_old_id_back_accepts_no_old_token() {
    let mut log = Log::default();
    let plan = plan(1, &[SMALL], true);
    log.upload_and_plan(&plan);
    let sound = log.sound();
    let old = log.grant(sound.id);
    log.give_back(sound.id, old, RequeueReason::Lost);
    log.renew_all(&older());
    log.renew_all(&ToolVersion::current());
    assert_eq!(log.sound(), sound);
    assert_eq!(log.report(&sound, old, &plan), Outcome::LeaseOver);
    let new = log.grant(sound.id);
    assert_eq!(log.report(&sound, old, &plan), Outcome::LeaseOver);
    assert_eq!(log.report(&sound, new, &plan), Outcome::JobCompleted);
}

#[test]
fn a_failed_job_is_renewed_once_it_is_tried_again() {
    let mut log = Log::default();
    let plan = plan(1, &[SMALL], true);
    let video = log.upload_and_plan(&plan);
    let sound = log.sound();
    log.fail_for_good(sound.id, "no codec");
    log.renew(&older(), [&sound]);
    assert!(log.record(video).failed.contains_key(&sound.id));
    log.start(1);
    log.renew_all(&older());
    assert_eq!(log.sound(), renewed(&sound, &older()));
}

/// Repair and garbage collection go by this.
#[test]
fn a_record_names_the_chunks_of_every_finished_job() {
    let mut log = Log::default();
    let plan = plan(2, &[SMALL, LARGE], true);
    let video = log.upload_and_plan(&plan);
    let mut made = BTreeSet::new();
    let mut last = log.state.last_video_change();
    while let Some(job) = log.find_job(|_| true) {
        let token = log.grant(job.id);
        assert_eq!(log.state.last_video_change(), last);
        log.report(&job, token, &plan);
        assert!(log.state.last_video_change() > last);
        last = log.state.last_video_change();
        let Encoded { init, segments, .. } = encoded(job.id, token);
        made.insert(init);
        made.extend(segments.iter().map(|segment| segment.chunk));
        let named: BTreeSet<_> = log.record(video).chunks().collect();
        assert_eq!(named, made);
    }
    assert_eq!(made.len(), 10);
}

#[test]
fn a_job_keeps_its_place_in_the_queue_until_it_is_given_up() {
    let mut log = Log::default();
    log.upload_and_plan(&plan(1, &[SMALL], true));
    let sound = log.sound();
    let since = |log: &Log| log.state.job(sound.id).unwrap().since;
    let first = since(&log);
    for reason in [RequeueReason::Lost, RequeueReason::Stopped] {
        let token = log.grant(sound.id);
        log.give_back(sound.id, token, reason);
        assert_eq!(since(&log), first);
    }
    log.fail_for_good(sound.id, "no sound");
    assert!(log.state.job(sound.id).is_none());
    log.start(1);
    assert!(since(&log) > first);
}
