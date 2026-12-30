use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use tokio::time::Instant;
use video_env::Clock;
use video_types::{
    Job, JobId, LeaseToken, LogPosition, ObjectId, Quality, Task, Timestamp, ToolVersion, WorkerId,
    api::{Health, WorkerStatus},
};

use super::{SilenceLimits, lost_nodes::LONGEST_PAUSE, worker_jobs::jobs_by_worker};
use crate::{
    State,
    state::{JobState, QueuedJob},
};

/// The largest size that comes before the others, so that a video can soon be watched.
const SMALL: Quality = Quality::new(360);
/// A part that takes so many times as long as the slowest finished one is given to a second worker.
const SLOW: u32 = 2;

/// What this node knows about the leases and the workers besides the log, for as long as it leads.
pub(super) struct Leases {
    limits: SilenceLimits,
    records: Mutex<Records>,
}

#[derive(Default)]
struct Records {
    leading: Option<Leading>,
    /// The jobs whose lease is on its way through the log. Nobody else should get one meanwhile.
    reserved: BTreeSet<JobId>,
}

struct Leading {
    term: u64,
    last_round: Instant,
    /// Since then, it has heard every worker that there is, without a pause.
    listens_since: Instant,
    running: BTreeMap<LeaseToken, Running>,
    /// The longest that a part of each size has taken.
    slowest: BTreeMap<(ObjectId, Quality), Duration>,
    workers: BTreeMap<WorkerId, Heard>,
}

/// The last word of a worker.
struct Heard {
    at: Instant,
    tool: ToolVersion,
}

struct Running {
    since: Instant,
    /// Otherwise the lease is older than this node knows.
    was_granted_here: bool,
    /// When its worker last named it. A lease starts with a fresh period.
    last_named: Instant,
}

impl Running {
    fn new(now: Instant, was_granted_here: bool) -> Self {
        Self {
            since: now,
            was_granted_here,
            last_named: now,
        }
    }
}

impl Records {
    /// Starts afresh with each new term. Returns `None` if the term is over.
    fn leading(&mut self, term: u64, now: Instant) -> Option<&mut Leading> {
        if self.leading.as_ref().is_none_or(|last| last.term < term) {
            self.leading = Some(Leading {
                term,
                last_round: now,
                listens_since: now,
                running: BTreeMap::new(),
                slowest: BTreeMap::new(),
                workers: BTreeMap::new(),
            });
        }
        self.leading.as_mut().filter(|leading| leading.term == term)
    }
}

/// Dropping it lets others have the job, if it was not leased.
pub(super) struct Reserved<'a> {
    pub(super) job_id: JobId,
    leases: &'a Leases,
}

impl Drop for Reserved<'_> {
    fn drop(&mut self) {
        self.leases.records().reserved.remove(&self.job_id);
    }
}

/// Who asks for a job, and when.
pub(super) struct Asking<'a> {
    pub(super) worker: WorkerId,
    pub(super) tool: &'a ToolVersion,
    pub(super) now: Timestamp,
}

impl Leases {
    pub(super) fn new(limits: SilenceLimits) -> Self {
        Self {
            limits,
            records: Mutex::default(),
        }
    }

    /// Chooses the next job for a worker. If none waits, it helps with one that is slow. `term` is
    /// the one in which this node leads, here and below.
    pub(super) fn reserve(
        &self,
        term: u64,
        state: &State,
        asking: &Asking<'_>,
        clock: &dyn Clock,
    ) -> Option<Reserved<'_>> {
        let now = clock.instant();
        let mut records = self.records();
        records.leading(term, now)?;
        let Records { leading, reserved } = &mut *records;
        let leading = leading.as_ref()?;
        let able = || {
            let jobs = state.jobs();
            jobs.filter(|queued| {
                queued.job.tool == *asking.tool && !reserved.contains(&queued.job.id)
            })
        };
        let waiting = able().filter(|queued| match queued.state {
            JobState::Waiting { not_before } => not_before <= asking.now,
            JobState::Running { .. } => false,
        });
        let slow = able().filter(|queued| leading.needs_help(queued, asking.worker, now));
        let next = waiting.min_by_key(|queued| turn(queued));
        let job_id = next.or_else(|| slow.min_by_key(|queued| turn(queued)))?;
        let job_id = job_id.job.id;
        reserved.insert(job_id);
        Some(Reserved {
            job_id,
            leases: self,
        })
    }

    /// Call this as soon as a lease has gone through the log.
    pub(super) fn granted(&self, term: u64, token: LeaseToken, clock: &dyn Clock) {
        let now = clock.instant();
        if let Some(leading) = self.records().leading(term, now) {
            leading.running.insert(token, Running::new(now, true));
        }
    }

    /// `tokens` are live, and `worker` has just named them.
    pub(super) fn heard(
        &self,
        term: u64,
        worker: WorkerId,
        tool: ToolVersion,
        tokens: &BTreeSet<LeaseToken>,
        clock: &dyn Clock,
    ) {
        let now = clock.instant();
        if let Some(leading) = self.records().leading(term, now) {
            leading.workers.insert(worker, Heard { at: now, tool });
            for token in tokens {
                let running = leading.running.entry(*token);
                running.or_insert(Running::new(now, false)).last_named = now;
            }
        }
    }

    pub(super) fn finished(&self, term: u64, token: LeaseToken, job: &Job, clock: &dyn Clock) {
        let now = clock.instant();
        let mut records = self.records();
        let Some(leading) = records.leading(term, now) else {
            return;
        };
        if let Some(running) = leading.running.remove(&token)
            && running.was_granted_here
            && let Some(kind) = kind(job)
        {
            let took = now.saturating_duration_since(running.since);
            let slowest = leading.slowest.entry(kind).or_default();
            *slowest = took.max(*slowest);
        }
    }

    /// The waiting jobs that only workers from before an update to `tool` could do. There are none
    /// until this node has listened for long enough to know all the workers.
    pub(super) fn outdated(
        &self,
        term: u64,
        state: &State,
        tool: &ToolVersion,
        clock: &dyn Clock,
    ) -> Vec<Job> {
        let now = clock.instant();
        let limit = self.limits.lease_over_after();
        let mut records = self.records();
        if records.leading(term, now).is_none() {
            return Vec::new();
        }
        let Records {
            leading: Some(leading),
            reserved,
        } = &mut *records
        else {
            return Vec::new();
        };
        leading.forget_silent(limit, now);
        let has_listened = now.saturating_duration_since(leading.listens_since) >= limit;
        if leading.has_paused(now) || !has_listened || !leading.has_worker_with(tool) {
            return Vec::new();
        }
        let outdated = state.jobs().filter(|queued| {
            let is_waiting = match queued.state {
                JobState::Waiting { .. } => true,
                JobState::Running { .. } => false,
            };
            is_waiting
                && !reserved.contains(&queued.job.id)
                && !leading.has_worker_with(&queued.job.tool)
        });
        outdated.map(|queued| queued.job.clone()).collect()
    }

    /// The workers that have not been silent for too long, and what they do.
    pub(super) fn workers(&self, term: u64, state: &State, clock: &dyn Clock) -> Vec<WorkerStatus> {
        let now = clock.instant();
        let mut records = self.records();
        let Some(leading) = records.leading(term, now) else {
            return Vec::new();
        };
        leading.forget_silent(self.limits.lease_over_after(), now);
        let mut jobs = jobs_by_worker(state);
        let workers = leading.workers.iter().map(|(&id, heard)| {
            let silence = heard.silence(now);
            WorkerStatus {
                id,
                health: if silence < self.limits.suspect_after() {
                    Health::Responding
                } else {
                    Health::NotResponding
                },
                millis_ago: u64::try_from(silence.as_millis()).unwrap_or(u64::MAX),
                tool: heard.tool.clone(),
                jobs: jobs.remove(&id).unwrap_or_default().into_values().collect(),
            }
        });
        workers.collect()
    }

    /// The leases whose workers have been silent for too long. Call this once a second.
    ///
    /// If a call comes much later than that, this node may have stood still and heard nobody, so
    /// every lease gets a fresh period.
    pub(super) fn silent(
        &self,
        term: u64,
        state: &State,
        clock: &dyn Clock,
    ) -> BTreeSet<LeaseToken> {
        let now = clock.instant();
        let mut records = self.records();
        let Some(leading) = records.leading(term, now) else {
            return BTreeSet::new();
        };
        let has_paused = leading.has_paused(now);
        leading.last_round = now;
        if has_paused {
            leading.listens_since = now;
        }
        let limit = self.limits.lease_over_after();
        leading.forget_silent(limit, now);
        let mut before = std::mem::take(&mut leading.running);
        let mut originals = BTreeSet::new();
        for queued in state.jobs() {
            originals.insert(queued.job.original);
            for lease in queued.state.leases() {
                let running = before.remove(&lease.token);
                let mut running = running.unwrap_or(Running::new(now, false));
                if has_paused {
                    running.last_named = now;
                }
                leading.running.insert(lease.token, running);
            }
        }
        leading
            .slowest
            .retain(|(original, _), _| originals.contains(original));
        let silence = |running: &Running| now.saturating_duration_since(running.last_named);
        let running = leading.running.iter();
        let silent = running.filter(|(_, running)| silence(running) >= limit);
        silent.map(|(token, _)| *token).collect()
    }

    fn records(&self) -> MutexGuard<'_, Records> {
        self.records.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Heard {
    fn silence(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.at)
    }
}

impl Leading {
    /// Every worker that starts has a new ID, so the old ones would pile up.
    fn forget_silent(&mut self, limit: Duration, now: Instant) {
        self.workers.retain(|_, heard| heard.silence(now) < limit);
    }

    /// This node may have stood still and heard nobody.
    fn has_paused(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.last_round) > LONGEST_PAUSE
    }

    fn has_worker_with(&self, tool: &ToolVersion) -> bool {
        self.workers.values().any(|heard| heard.tool == *tool)
    }

    /// Whether another worker than the one that has the job should try it as well.
    fn needs_help(&self, queued: &QueuedJob, asking: WorkerId, now: Instant) -> bool {
        let JobState::Running {
            lease,
            second: None,
        } = queued.state
        else {
            return false;
        };
        let slowest = kind(&queued.job).and_then(|kind| self.slowest.get(&kind));
        let (Some(slowest), Some(running)) = (slowest, self.running.get(&lease.token)) else {
            return false;
        };
        let so_far = now.saturating_duration_since(running.since);
        lease.worker != asking && so_far > slowest.saturating_mul(SLOW)
    }
}

/// Only the parts of one size are alike enough to say that one of them is slow.
fn kind(job: &Job) -> Option<(ObjectId, Quality)> {
    match job.task {
        Task::Probe | Task::Sound { .. } => None,
        Task::Part { quality, .. } => Some((job.original, quality)),
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Urgency {
    /// Nothing else can start before it.
    First,
    /// The first version of a video needs it.
    Soon,
    Later,
}

/// The job with the lowest one comes first. A second video can therefore be watched before the first
/// one has all its sizes.
fn turn(queued: &QueuedJob) -> (Urgency, LogPosition, Option<u32>) {
    let (urgency, part) = match queued.job.task {
        Task::Probe => (Urgency::First, None),
        Task::Sound { .. } => (Urgency::Soon, None),
        Task::Part { quality, part, .. } if quality <= SMALL => (Urgency::Soon, Some(part.number)),
        Task::Part { part, .. } => (Urgency::Later, Some(part.number)),
    };
    (urgency, queued.since, part)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use video_types::{
        ChunkId, Command, Encoded, Entry, FileKind, FrameRate, JobOutput, Object, Outcome, Plan,
        Rendition, RequestId, Segment, Timing, UploadId, VideoFormat, VideoId, api::WorkerTask,
    };

    use super::*;
    use crate::apply;

    const NOTHING: BTreeSet<LeaseToken> = BTreeSet::new();
    const ONE: WorkerId = WorkerId::from_bytes([1; 16]);
    const TWO: WorkerId = WorkerId::from_bytes([2; 16]);

    /// Milliseconds since the start of the test.
    struct Fixed(Instant, u64);

    impl Clock for Fixed {
        fn now(&self) -> Timestamp {
            Timestamp::from_millis(self.1)
        }

        fn instant(&self) -> Instant {
            self.0 + Duration::from_millis(self.1)
        }
    }

    fn plan(parts: u32) -> Plan {
        let number = |number| NonZeroU32::new(number).unwrap();
        let rendition = Rendition {
            width: 1,
            height: 1,
            max_bitrate: 1,
        };
        Plan {
            timing: Timing {
                origin_micros: 0,
                frame_rate: FrameRate::Fps25,
                frames_per_keyframe: number(1),
                keyframes_per_segment: number(1),
            },
            frames: number(parts),
            segments_per_part: number(1),
            renditions: [360, 720]
                .map(|size| (Quality::new(size), rendition))
                .into(),
            sound_bitrate: Some(1),
        }
    }

    struct Leader {
        state: State,
        leases: Leases,
        entries: u64,
        start: Instant,
        millis: u64,
    }

    impl Leader {
        fn new() -> Self {
            Self {
                state: State::default(),
                leases: Leases::new(SilenceLimits::default()),
                entries: 0,
                start: video_env::Env::real().clock.instant(),
                millis: 0,
            }
        }

        fn clock(&self) -> Fixed {
            Fixed(self.start, self.millis)
        }

        fn write(&mut self, command: Command) -> Outcome {
            self.entries += 1;
            let entry = Entry {
                request_id: RequestId::from_bytes(u128::from(self.entries).to_be_bytes()),
                proposed_at: Timestamp::from_millis(self.millis),
                command,
            };
            apply(&mut self.state, LogPosition::new(self.entries), entry)
        }

        fn upload(&mut self, name: &str) -> ObjectId {
            self.upload_as(name, name)
        }

        fn upload_as(&mut self, title: &str, data: &str) -> ObjectId {
            let id = self.entries as u8;
            let (upload_id, video_id) = (
                UploadId::from_bytes([id; 16]),
                VideoId::from_bytes([id; 16]),
            );
            let object = Object::new(1, 1, vec![ChunkId::of(data.as_bytes())]).unwrap();
            let original = object.id();
            self.write(Command::OpenUpload {
                upload_id,
                deadline: Timestamp::from_millis(u64::MAX),
            });
            self.write(Command::CommitVideo {
                upload_id,
                video_id,
                title: title.into(),
                name: "talk.mp4".into(),
                media_type: "video/mp4".into(),
                kind: FileKind::Video(VideoFormat::Mp4),
                first_job: Some(Job::new(original, ToolVersion::current(), Task::Probe)),
                object,
                owner: None,
            });
            original
        }

        fn reserve(&self, worker: WorkerId) -> Option<Reserved<'_>> {
            let asking = Asking {
                worker,
                tool: &ToolVersion::current(),
                now: Timestamp::from_millis(self.millis),
            };
            self.leases.reserve(1, &self.state, &asking, &self.clock())
        }

        fn lease(&mut self, worker: WorkerId) -> Option<(Job, LeaseToken)> {
            let job_id = self.reserve(worker)?.job_id;
            let job = self.state.job(job_id).unwrap().job.clone();
            let deadline = Timestamp::from_millis(u64::MAX);
            let granted = self.write(Command::GrantLease {
                job_id,
                worker,
                deadline,
            });
            let Outcome::LeaseGranted(token) = granted else {
                panic!("{granted:?}");
            };
            self.leases.granted(1, token, &self.clock());
            Some((job, token))
        }

        fn finish(&mut self, job: &Job, token: LeaseToken) {
            let (output, next_jobs) = match job.task {
                Task::Probe => (
                    JobOutput::Planned(plan(2)),
                    plan(2).jobs(job.original, &job.tool),
                ),
                Task::Sound { .. } | Task::Part { .. } => {
                    let segment = Segment {
                        chunk: ChunkId::of(b"segment"),
                        size: 7,
                        duration_micros: 1,
                    };
                    let encoded = Encoded {
                        init: ChunkId::of(b"init"),
                        codec: "codec".into(),
                        segments: vec![segment],
                    };
                    (JobOutput::Encoded(encoded), Vec::new())
                }
            };
            let done = self.write(Command::CompleteJob {
                job_id: job.id,
                token,
                output,
                next_jobs,
            });
            assert_eq!(done, Outcome::JobCompleted);
            self.leases.finished(1, token, job, &self.clock());
        }

        fn hear(&self, worker: WorkerId, tokens: &BTreeSet<LeaseToken>) {
            let tool = ToolVersion::current();
            self.leases.heard(1, worker, tool, tokens, &self.clock());
        }

        fn workers(&self, term: u64) -> Vec<WorkerStatus> {
            self.leases.workers(term, &self.state, &self.clock())
        }

        fn hear_new(&self, worker: WorkerId) {
            let tool = newer();
            self.leases.heard(1, worker, tool, &NOTHING, &self.clock());
        }

        /// How many jobs a leader with newer tools would renew.
        fn outdated(&self, term: u64) -> usize {
            let jobs = self
                .leases
                .outdated(term, &self.state, &newer(), &self.clock());
            jobs.len()
        }

        fn silent(&self, term: u64) -> BTreeSet<LeaseToken> {
            self.leases.silent(term, &self.state, &self.clock())
        }

        /// Looks once a second, as the leader does, until so many seconds have passed.
        fn silent_after(&mut self, seconds: u64) -> BTreeSet<LeaseToken> {
            for _ in 1..seconds {
                self.millis += 1_000;
                self.silent(1);
            }
            self.millis += 1_000;
            self.silent(1)
        }
    }

    fn newer() -> ToolVersion {
        ToolVersion::new("newer tools")
    }

    /// Looks once a second for so long, while workers with these tools stay in touch.
    fn listen(leader: &mut Leader, seconds: u64, old: &[WorkerId], new: &[WorkerId]) {
        for _ in 0..seconds {
            leader.millis += 1_000;
            leader.silent(1);
            old.iter().for_each(|worker| leader.hear(*worker, &NOTHING));
            new.iter().for_each(|worker| leader.hear_new(*worker));
        }
    }

    fn describe(job: &Job) -> String {
        match job.task {
            Task::Probe => "probe".into(),
            Task::Sound { .. } => "sound".into(),
            Task::Part { quality, part, .. } => format!("{quality} {}", part.number),
        }
    }

    #[test]
    fn every_video_can_be_watched_before_any_has_its_large_size() {
        let mut leader = Leader::new();
        let first = leader.upload("first");
        let second = leader.upload("second");
        let mut order = Vec::new();
        while let Some((job, token)) = leader.lease(ONE) {
            let video = if job.original == first {
                "first"
            } else {
                "second"
            };
            assert!(job.original == first || job.original == second);
            order.push(format!("{video} {}", describe(&job)));
            leader.finish(&job, token);
        }
        let expected = [
            "first probe",
            "second probe",
            "first sound",
            "first 360p 0",
            "first 360p 1",
            "second sound",
            "second 360p 0",
            "second 360p 1",
            "first 720p 0",
            "first 720p 1",
            "second 720p 0",
            "second 720p 1",
        ];
        assert_eq!(order, expected);
    }

    #[test]
    fn a_worker_gets_only_what_it_can_do_now() {
        let mut leader = Leader::new();
        leader.upload("talk");
        let other = Asking {
            worker: ONE,
            tool: &ToolVersion::new("another"),
            now: Timestamp::default(),
        };
        let reserved = leader
            .leases
            .reserve(1, &leader.state, &other, &leader.clock());
        assert!(reserved.is_none());
        drop(reserved);

        let (job, token) = leader.lease(ONE).unwrap();
        leader.write(Command::RequeueJob {
            job_id: job.id,
            token,
            reason: video_types::RequeueReason::Lost,
            not_before: Timestamp::from_millis(10_000),
        });
        for (millis, is_there) in [(9_999, false), (10_000, true)] {
            leader.millis = millis;
            assert_eq!(leader.reserve(ONE).is_some(), is_there, "{millis}");
        }
    }

    #[test]
    fn two_that_ask_at_once_get_different_jobs() {
        let mut leader = Leader::new();
        leader.upload("first");
        leader.upload("second");
        let one = leader.reserve(ONE).unwrap();
        let two = leader.reserve(TWO).unwrap();
        assert_ne!(one.job_id, two.job_id);
        assert!(leader.reserve(TWO).is_none());
        let first = one.job_id;
        drop(one);
        assert_eq!(leader.reserve(TWO).unwrap().job_id, first);
    }

    #[test]
    fn another_worker_helps_with_a_part_that_takes_twice_as_long() {
        let mut leader = Leader::new();
        leader.upload("talk");
        let (probe, token) = leader.lease(ONE).unwrap();
        leader.finish(&probe, token);
        let mut slow = None;
        while let Some((job, token)) = leader.lease(ONE) {
            if describe(&job) == "720p 1" {
                slow = Some((job, leader.millis));
                break;
            }
            leader.millis += if describe(&job) == "720p 0" {
                4_000
            } else {
                1_000
            };
            leader.finish(&job, token);
        }
        let (slow, started) = slow.unwrap();
        leader.millis = started + 8_000;
        assert!(leader.reserve(TWO).is_none());
        leader.millis += 1;
        assert!(leader.reserve(ONE).is_none(), "it has the job already");
        let (job, _) = leader.lease(TWO).unwrap();
        assert_eq!(job, slow);
        let three = WorkerId::from_bytes([3; 16]);
        assert!(leader.lease(three).is_none(), "two are enough");
    }

    #[test]
    fn a_lease_is_over_30_seconds_after_its_worker_last_named_it() {
        let mut leader = Leader::new();
        leader.upload("first");
        leader.upload("second");
        let (_, kept) = leader.lease(ONE).unwrap();
        let (_, lost) = leader.lease(TWO).unwrap();
        for _ in 0..29 {
            assert!(leader.silent_after(1).is_empty());
            leader.hear(ONE, &[kept].into());
        }
        assert_eq!(leader.silent_after(1), [lost].into());
        let both = [kept, lost].into();
        leader.hear(ONE, &both);
        assert!(leader.silent_after(29).is_empty());
        assert_eq!(leader.silent_after(1), both);
    }

    #[test]
    fn a_new_leader_gives_every_lease_a_fresh_period() {
        let mut leader = Leader::new();
        leader.upload("talk");
        let (_, token) = leader.lease(ONE).unwrap();
        assert!(leader.silent_after(29).is_empty());
        for second in 0..30 {
            assert!(leader.silent(2).is_empty(), "{second}");
            leader.millis += 1_000;
        }
        assert_eq!(leader.silent(2), [token].into());
        assert!(leader.silent(1).is_empty(), "that term is over");
    }

    #[test]
    fn a_leader_that_stood_still_gives_every_lease_a_fresh_period() {
        let mut leader = Leader::new();
        leader.upload("talk");
        let (_, token) = leader.lease(ONE).unwrap();
        assert!(leader.silent_after(20).is_empty());
        leader.millis += 60_000;
        assert!(leader.silent(1).is_empty());
        assert!(leader.silent_after(29).is_empty());
        assert_eq!(leader.silent_after(1), [token].into());
    }

    #[test]
    fn jobs_are_outdated_once_all_workers_with_their_tools_were_silent_for_30_seconds() {
        let mut leader = Leader::new();
        leader.upload("first");
        leader.upload("second");
        listen(&mut leader, 60, &[ONE], &[TWO]);
        assert_eq!(leader.outdated(1), 0);
        listen(&mut leader, 29, &[], &[TWO]);
        assert_eq!(leader.outdated(1), 0);
        listen(&mut leader, 1, &[], &[TWO]);
        assert_eq!(leader.outdated(1), 2);
        assert_eq!(leader.outdated(0), 0, "that term is over");
    }

    #[test]
    fn nothing_is_outdated_without_a_worker_that_could_do_it() {
        let mut leader = Leader::new();
        leader.upload("talk");
        listen(&mut leader, 60, &[], &[]);
        assert_eq!(leader.outdated(1), 0);
        leader.hear_new(TWO);
        assert_eq!(leader.outdated(1), 1);
    }

    #[test]
    fn a_new_leader_listens_for_30_seconds_before_anything_is_outdated() {
        let mut leader = Leader::new();
        leader.upload("talk");
        leader.silent(1);
        listen(&mut leader, 29, &[], &[TWO]);
        assert_eq!(leader.outdated(1), 0);
        listen(&mut leader, 1, &[], &[TWO]);
        assert_eq!(leader.outdated(1), 1);
        assert_eq!(leader.outdated(2), 0);
    }

    /// An old worker may have named its leases while the leader stood still.
    #[test]
    fn a_leader_that_stood_still_listens_again_before_anything_is_outdated() {
        let mut leader = Leader::new();
        leader.upload("talk");
        listen(&mut leader, 60, &[], &[TWO]);
        leader.millis += 10_000;
        leader.hear_new(TWO);
        assert_eq!(
            leader.outdated(1),
            0,
            "it has not looked for silent workers yet"
        );
        listen(&mut leader, 30, &[], &[TWO]);
        assert_eq!(leader.outdated(1), 0);
        listen(&mut leader, 1, &[], &[TWO]);
        assert_eq!(leader.outdated(1), 1);
    }

    #[test]
    fn a_job_that_is_leased_or_about_to_be_is_not_outdated() {
        let mut leader = Leader::new();
        leader.upload("first");
        leader.upload("second");
        let (_, token) = leader.lease(ONE).unwrap();
        listen(&mut leader, 60, &[], &[TWO]);
        assert_eq!(leader.outdated(1), 1);
        let reserved = leader.reserve(ONE).unwrap();
        assert_eq!(leader.outdated(1), 0);
        drop(reserved);
        let job_id = leader.state.leased(token).unwrap().0.job.id;
        leader.write(Command::RequeueJob {
            job_id,
            token,
            reason: video_types::RequeueReason::Lost,
            not_before: Timestamp::default(),
        });
        assert_eq!(leader.outdated(1), 2);
    }

    #[test]
    fn a_worker_is_listed_until_it_was_silent_for_as_long_as_a_lease_lasts() {
        let mut leader = Leader::new();
        leader.hear(ONE, &NOTHING);
        let expected = [
            (0, Some(Health::Responding)),
            (4_999, Some(Health::Responding)),
            (5_000, Some(Health::NotResponding)),
            (29_999, Some(Health::NotResponding)),
            (30_000, None),
        ];
        for (millis, health) in expected {
            leader.millis = millis;
            let worker = health.map(|health| WorkerStatus {
                id: ONE,
                health,
                millis_ago: millis,
                tool: ToolVersion::current(),
                jobs: Vec::new(),
            });
            assert_eq!(leader.workers(1), Vec::from_iter(worker), "{millis}");
        }
    }

    #[test]
    fn a_new_leader_lists_only_the_workers_that_it_has_heard() {
        let leader = Leader::new();
        leader.hear(ONE, &NOTHING);
        assert_eq!(leader.workers(1).len(), 1);
        assert_eq!(leader.workers(2), []);
        assert_eq!(leader.workers(1), [], "that term is over");
        leader.hear(ONE, &NOTHING);
        assert_eq!(leader.workers(2), [], "a word from that term came late");
    }

    #[test]
    fn workers_that_start_again_and_again_do_not_pile_up() {
        let mut leader = Leader::new();
        for number in 0..100 {
            leader.hear(WorkerId::from_bytes([number; 16]), &NOTHING);
            leader.silent_after(1);
        }
        let records = leader.leases.records();
        assert_eq!(records.leading.as_ref().unwrap().workers.len(), 29);
    }

    #[test]
    fn each_worker_shows_its_jobs_in_the_words_of_the_web_page() {
        let mut leader = Leader::new();
        leader.upload_as("oldest", "same");
        leader.millis = 1;
        leader.upload_as("newer", "same");
        leader.upload("other");
        leader.hear(ONE, &NOTHING);
        leader.hear(TWO, &NOTHING);
        let shown = |leader: &Leader| {
            let workers = leader.workers(1).into_iter();
            let jobs = workers.map(|worker| {
                let jobs = worker.jobs.into_iter();
                jobs.map(|job| (job.title, job.task)).collect::<Vec<_>>()
            });
            jobs.collect::<Vec<_>>()
        };
        let part = |quality, number| WorkerTask::Part {
            quality: Quality::new(quality),
            number,
            count: 2,
        };
        assert_eq!(shown(&leader), [[], []]);

        let (first, token) = leader.lease(ONE).unwrap();
        leader.lease(TWO).unwrap();
        let probe = |title: &str| vec![(title.to_owned(), WorkerTask::Probe)];
        assert_eq!(shown(&leader), [probe("oldest"), probe("other")]);

        leader.finish(&first, token);
        for _ in 0..3 {
            leader.lease(ONE).unwrap();
        }
        let tasks = [WorkerTask::Sound, part(360, 0), part(360, 1)];
        let own = tasks.map(|task| ("oldest".to_owned(), task));
        assert_eq!(shown(&leader), [own.to_vec(), probe("other")]);
    }

    #[test]
    fn a_slow_job_shows_at_both_of_its_workers() {
        let mut leader = Leader::new();
        leader.upload("talk");
        while let Some((job, token)) = leader.lease(ONE) {
            if describe(&job) == "720p 1" {
                break;
            }
            leader.millis += 1_000;
            leader.finish(&job, token);
        }
        leader.millis += 2_001;
        leader.lease(TWO).unwrap();
        leader.hear(ONE, &NOTHING);
        leader.hear(TWO, &NOTHING);
        let [one, two] = leader.workers(1).try_into().unwrap();
        assert_eq!(one.jobs.len(), 1);
        assert_eq!(one.jobs, two.jobs);
    }
}
