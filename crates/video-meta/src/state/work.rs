//! The queue of jobs, and what the finished ones have made of each original.

use std::{collections::BTreeMap, sync::Arc};

use serde::{Deserialize, Serialize};
use video_types::{
    Encoded, FailedJob, Job, JobId, JobOutput, LeaseToken, LogPosition, MOST_JOBS, ObjectId,
    Outcome, Plan, Planned, Processing, Progress, Quality, RequeueReason, Task, Timestamp,
    ToolVersion, Version, VersionNumber, VideoEvent, WorkerId,
};

use super::outbox::Outbox;

const MOST_RETRIES: u32 = 3;
const MOST_LOSSES: u32 = 10;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Work {
    records: BTreeMap<ObjectId, Arc<Processing>>,
    /// Every job that is neither done nor given up.
    queue: BTreeMap<JobId, QueuedJob>,
    /// Never goes back, not even when an original is deleted.
    last_token: LeaseToken,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedJob {
    pub job: Job,
    pub state: JobState,
    /// The entry that has put it into the queue. Older jobs come first.
    pub since: LogPosition,
    pub failures: u32,
    losses: u32,
    last_error: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Waiting {
        not_before: Timestamp,
    },
    /// The second lease is for another worker, if the first one is slow.
    Running {
        lease: Lease,
        second: Option<Lease>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub token: LeaseToken,
    pub worker: WorkerId,
    pub deadline: Timestamp,
}

impl JobState {
    pub fn leases(&self) -> impl Iterator<Item = Lease> + use<> {
        let leases = match *self {
            Self::Waiting { .. } => [None, None],
            Self::Running { lease, second } => [Some(lease), second],
        };
        leases.into_iter().flatten()
    }

    /// Returns `None` if there is no room for another lease.
    fn with(self, new: Lease) -> Option<Self> {
        let (lease, second) = match self {
            Self::Waiting { .. } => (new, None),
            Self::Running {
                lease,
                second: None,
            } => (lease, Some(new)),
            Self::Running {
                second: Some(_), ..
            } => return None,
        };
        Some(Self::Running { lease, second })
    }

    /// Returns `None` if the job has no such lease.
    fn without(self, token: LeaseToken, not_before: Timestamp) -> Option<Self> {
        self.leases().find(|lease| lease.token == token)?;
        let mut others = self.leases().filter(|lease| lease.token != token);
        Some(match others.next() {
            Some(lease) => Self::Running {
                lease,
                second: None,
            },
            None => Self::Waiting { not_before },
        })
    }
}

impl QueuedJob {
    fn new(job: Job, since: LogPosition) -> Self {
        Self {
            job,
            state: JobState::Waiting {
                not_before: Timestamp::default(),
            },
            since,
            failures: 0,
            losses: 0,
            last_error: String::new(),
        }
    }

    /// While another lease goes on, the job can still succeed.
    fn reason_to_give_up(&self) -> Option<String> {
        match self.state {
            JobState::Running { .. } => None,
            JobState::Waiting { .. } if self.losses >= MOST_LOSSES => {
                Some(format!("{MOST_LOSSES} workers were lost while they ran it"))
            }
            JobState::Waiting { .. } => {
                (self.failures > MOST_RETRIES).then(|| self.last_error.clone())
            }
        }
    }
}

impl Work {
    pub(super) fn record(&self, original: ObjectId) -> Option<&Arc<Processing>> {
        self.records.get(&original)
    }

    pub(super) fn records(&self) -> impl Iterator<Item = &Arc<Processing>> {
        self.records.values()
    }

    pub(super) fn queue(&self) -> impl Iterator<Item = &QueuedJob> {
        self.queue.values()
    }

    pub(super) fn queued(&self, id: JobId) -> Option<&QueuedJob> {
        self.queue.get(&id)
    }

    /// Returns whether this has changed the record.
    pub(super) fn start(
        &mut self,
        position: LogPosition,
        original: ObjectId,
        first_job: Job,
    ) -> bool {
        let Some(record) = self.records.get_mut(&original) else {
            let record = Processing {
                progress: Progress::Unplanned,
                failed: BTreeMap::new(),
            };
            self.records.insert(original, Arc::new(record));
            self.enqueue(position, first_job);
            return true;
        };
        if record.failed.is_empty() {
            return false;
        }
        let failed = std::mem::take(&mut Arc::make_mut(record).failed);
        for failed in failed.into_values() {
            self.enqueue(position, failed.job);
        }
        true
    }

    /// A job keeps its place in the queue. With other tools, its earlier failures say nothing.
    pub(super) fn renew(&mut self, tool: &ToolVersion, jobs: BTreeMap<JobId, JobId>) {
        for (old, new) in jobs {
            let is_waiting = self
                .queue
                .get(&old)
                .is_some_and(|queued| match queued.state {
                    JobState::Waiting { .. } => true,
                    JobState::Running { .. } => false,
                });
            if is_waiting
                && !self.queue.contains_key(&new)
                && let Some(QueuedJob { job, since, .. }) = self.queue.remove(&old)
            {
                let job = Job {
                    id: new,
                    tool: tool.clone(),
                    ..job
                };
                self.enqueue(since, job);
            }
        }
    }

    /// For an original that no video uses any more.
    pub(super) fn forget(&mut self, original: ObjectId) {
        self.records.remove(&original);
        self.queue
            .retain(|_, queued| queued.job.original != original);
    }

    pub(super) fn grant(
        &mut self,
        now: Timestamp,
        job_id: JobId,
        worker: WorkerId,
        deadline: Timestamp,
    ) -> Outcome {
        let token = self.last_token.next();
        let lease = Lease {
            token,
            worker,
            deadline,
        };
        let Some(queued) = self.queue.get_mut(&job_id).filter(|_| deadline > now) else {
            return Outcome::LeaseRefused;
        };
        let Some(state) = queued.state.with(lease) else {
            return Outcome::LeaseRefused;
        };
        queued.state = state;
        self.last_token = token;
        Outcome::LeaseGranted(token)
    }

    pub(super) fn complete(
        &mut self,
        (position, now): (LogPosition, Timestamp),
        job_id: JobId,
        token: LeaseToken,
        output: JobOutput,
        next_jobs: Vec<Job>,
        outbox: &mut Outbox,
    ) -> Outcome {
        let Some(queued) = self.queue.get(&job_id) else {
            return Outcome::LeaseOver;
        };
        let mut leases = queued.state.leases();
        if !leases.any(|lease| lease.token == token && lease.deadline > now) {
            return Outcome::LeaseOver;
        }
        let original = queued.job.original;
        let Some(record) = self.records.get_mut(&original) else {
            return Outcome::LeaseOver;
        };
        if !fits(&queued.job.task, &record.progress, &output, &next_jobs) {
            return Outcome::OutputRefused;
        }
        if let Some(event) = store(original, Arc::make_mut(record), &queued.job.task, output) {
            outbox.add((position, now), event);
        }
        self.queue.remove(&job_id);
        for job in next_jobs {
            self.enqueue(position, job);
        }
        Outcome::JobCompleted
    }

    /// `at` is the position and the time of the entry.
    pub(super) fn requeue(
        &mut self,
        at: (LogPosition, Timestamp),
        job_id: JobId,
        token: LeaseToken,
        reason: RequeueReason,
        not_before: Timestamp,
        outbox: &mut Outbox,
    ) -> Outcome {
        let Some(queued) = self.queue.get_mut(&job_id) else {
            return Outcome::LeaseOver;
        };
        let Some(state) = queued.state.without(token, not_before) else {
            return Outcome::LeaseOver;
        };
        queued.state = state;
        match reason {
            RequeueReason::Failed(error) => {
                queued.failures = queued.failures.saturating_add(1);
                queued.last_error = error;
            }
            RequeueReason::Lost => queued.losses = queued.losses.saturating_add(1),
            RequeueReason::Stopped => {}
        }
        let Some(reason) = queued.reason_to_give_up() else {
            return Outcome::JobRequeued;
        };
        if let Some(QueuedJob { job, .. }) = self.queue.remove(&job_id)
            && let Some(record) = self.records.get_mut(&job.original)
        {
            let (original, record) = (job.original, Arc::make_mut(record));
            record.failed.insert(job_id, FailedJob { job, reason });
            outbox.add(at, VideoEvent::ProcessingFailed { original });
            if let Some(version) = publish(record) {
                outbox.add(at, VideoEvent::VersionPublished { original, version });
            }
        }
        Outcome::JobFailed
    }

    /// The next token becomes the number of the attempt.
    #[cfg(feature = "sim")]
    pub(super) fn count_tokens_of(&mut self, job_id: JobId) {
        if let Some(queued) = self.queue.get(&job_id) {
            let running = queued.state.leases().count() as u64;
            let before = u64::from(queued.failures) + u64::from(queued.losses) + running;
            self.last_token = LeaseToken::new(before);
        }
    }

    #[cfg(feature = "sim")]
    pub(super) fn end_leases_of(&mut self, job_id: JobId) {
        if let Some(queued) = self.queue.get_mut(&job_id) {
            queued.state = JobState::Waiting {
                not_before: Timestamp::default(),
            };
        }
    }

    fn enqueue(&mut self, position: LogPosition, job: Job) {
        self.queue.insert(job.id, QueuedJob::new(job, position));
    }
}

fn fits(task: &Task, progress: &Progress, output: &JobOutput, next_jobs: &[Job]) -> bool {
    match (task, progress, output) {
        (Task::Probe, Progress::Unplanned, JobOutput::Planned(plan)) => {
            is_carried_out_by(plan, next_jobs)
        }
        (Task::Probe, Progress::Unplanned, JobOutput::Refused(_)) => next_jobs.is_empty(),
        (
            Task::Sound { .. } | Task::Part { .. },
            Progress::Planned(_),
            JobOutput::Encoded(encoded),
        ) => !encoded.segments.is_empty() && next_jobs.is_empty(),
        (
            Task::Probe | Task::Sound { .. } | Task::Part { .. },
            Progress::Unplanned | Progress::Refused(_) | Progress::Planned(_),
            JobOutput::Planned(_) | JobOutput::Refused(_) | JobOutput::Encoded(_),
        ) => false,
    }
}

fn is_carried_out_by(plan: &Plan, jobs: &[Job]) -> bool {
    let count = plan.job_count();
    count <= MOST_JOBS && u64::try_from(jobs.len()) == Ok(count)
}

fn store(
    original: ObjectId,
    record: &mut Processing,
    task: &Task,
    output: JobOutput,
) -> Option<VideoEvent> {
    match output {
        JobOutput::Planned(plan) => {
            record.progress = Progress::Planned(Planned {
                plan,
                sound: None,
                parts: BTreeMap::new(),
                versions: BTreeMap::new(),
            });
            None
        }
        JobOutput::Refused(reason) => {
            record.progress = Progress::Refused(reason);
            Some(VideoEvent::ProcessingFailed { original })
        }
        JobOutput::Encoded(encoded) => {
            if let Progress::Planned(planned) = &mut record.progress {
                keep(planned, task, encoded);
            }
            let version = publish(record)?;
            Some(VideoEvent::VersionPublished { original, version })
        }
    }
}

fn keep(planned: &mut Planned, task: &Task, encoded: Encoded) {
    match task {
        Task::Probe => {}
        Task::Sound { .. } => planned.sound = Some(encoded),
        Task::Part { quality, part, .. } => {
            let parts = planned.parts.entry(*quality).or_default();
            parts.insert(part.number, encoded);
        }
    }
}

/// Publishes the next version if there is more to play than in the last one. All sizes wait for the
/// sound, unless there will be none.
fn publish(record: &mut Processing) -> Option<VersionNumber> {
    let Progress::Planned(planned) = &mut record.progress else {
        return None;
    };
    let mut failed = record.failed.values().map(|failed| &failed.job.task);
    let has_sound = planned.sound.is_some();
    let is_silent = planned.plan.sound_bitrate.is_none();
    if !has_sound && !is_silent && !failed.any(|task| matches!(task, Task::Sound { .. })) {
        return None;
    }
    let is_complete = |quality: &Quality| {
        let parts = planned.parts.get(quality);
        parts.is_some_and(|parts| (0..planned.plan.part_count()).all(|n| parts.contains_key(&n)))
    };
    let qualities = planned.plan.renditions.keys().copied();
    let version = Version {
        qualities: qualities.filter(is_complete).collect(),
        has_sound,
    };
    let last = planned.versions.last_key_value();
    if version.qualities.is_empty() || last.is_some_and(|(_, last)| *last == version) {
        return None;
    }
    let number = last.map(|(number, _)| *number).unwrap_or_default().next();
    planned.versions.insert(number, version);
    Some(number)
}
