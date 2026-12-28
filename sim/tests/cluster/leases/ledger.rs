use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Add,
    rc::Rc,
    time::Duration,
};

use video_types::{
    Command, Entry, Job, JobId, LeaseToken, LogPosition, ObjectId, Outcome, RequestId,
    RequeueReason, Timestamp, VideoId,
};

use crate::nodes::Node;

/// As long as the group remembers the answer to a request.
const REQUEST_MEMORY: Duration = Duration::from_hours(12);

/// Works out from the log alone which leases are live, and which results may therefore count.
/// `apply` has to agree.
#[derive(Default)]
pub struct Ledger {
    now: Timestamp,
    last: LogPosition,
    answers: BTreeMap<RequestId, (Timestamp, Outcome)>,
    videos: BTreeMap<VideoId, ObjectId>,
    originals: BTreeMap<JobId, ObjectId>,
    given: BTreeSet<LeaseToken>,
    live: BTreeMap<LeaseToken, Lease>,
    counts: Counts,
}

struct Lease {
    job: JobId,
    deadline: Timestamp,
}

/// How often each thing happened to a job.
#[derive(Debug, Clone, Copy, Default)]
pub struct Counts {
    pub done: u32,
    pub lost: u32,
    pub stopped: u32,
    pub failed: u32,
    pub helped: u32,
    /// Results that came with a token that was over.
    pub late: u32,
    /// Waiting jobs that newer tools got.
    pub renewed: u32,
}

impl Ledger {
    pub fn counts(&self) -> Counts {
        self.counts
    }

    /// Call this after every step. No node can then have an entry that nobody has applied, not even
    /// one in a snapshot.
    pub fn read(&mut self, nodes: &[Rc<Node>]) {
        let mut new = BTreeMap::new();
        for node in nodes {
            for (position, entry, outcome) in node.take_applied() {
                if position > self.last {
                    let known = new.insert(position, (entry, outcome.clone()));
                    let known = known.map(|(_, known)| known);
                    let agree = known.as_ref().is_none_or(|known| *known == outcome);
                    assert!(agree, "two nodes disagree: {known:?} and {outcome:?}");
                }
            }
        }
        for (position, (entry, outcome)) in new {
            self.last = position;
            self.follow(entry, outcome);
        }
    }

    fn follow(&mut self, entry: Entry, outcome: Outcome) {
        self.now = self.now.max(entry.proposed_at);
        let now = self.now;
        self.answers.retain(|_, (until, _)| *until >= now);
        if let Some((_, first)) = self.answers.get(&entry.request_id) {
            assert_eq!(*first, outcome, "a repeated request got another answer");
            return;
        }
        let until = now.saturating_add(REQUEST_MEMORY);
        let answer = (until, outcome.clone());
        self.answers.insert(entry.request_id, answer);

        match entry.command {
            Command::CommitVideo {
                video_id,
                object,
                first_job,
                ..
            } => {
                self.note(first_job);
                if outcome == Outcome::VideoCommitted(video_id) {
                    self.videos.insert(video_id, object.id());
                }
            }
            Command::DeleteVideo { video_id } => {
                if let Some(original) = self.videos.remove(&video_id) {
                    self.end_leases_of_unused(original);
                }
            }
            Command::StartProcessing { first_job, .. } => self.note([first_job]),
            Command::GrantLease {
                job_id, deadline, ..
            } => {
                if let Outcome::LeaseGranted(token) = outcome {
                    let is_new = self.given.insert(token);
                    assert!(is_new, "rule 3: the token {token} was given out twice");
                    let others = self.live.values().filter(|lease| lease.job == job_id);
                    let others = others.count();
                    assert!(others < 2, "rule 3: {job_id} has three leases");
                    self.counts.helped += others as u32;
                    let lease = Lease {
                        job: job_id,
                        deadline,
                    };
                    self.live.insert(token, lease);
                }
            }
            Command::CompleteJob {
                job_id,
                token,
                next_jobs,
                ..
            } => {
                let is_live = self.is_live(job_id, token);
                let is_accepted = outcome == Outcome::JobCompleted;
                assert!(
                    is_live || !is_accepted,
                    "rule 3: {job_id} got a result with the token {token}, which is over"
                );
                assert!(
                    !is_live || outcome != Outcome::LeaseOver,
                    "{job_id} got no result, although the token {token} is live"
                );
                if is_accepted {
                    self.counts.done += 1;
                    self.live.retain(|_, lease| lease.job != job_id);
                    self.note(next_jobs);
                } else {
                    self.counts.late += u32::from(!is_live);
                }
            }
            Command::RequeueJob {
                job_id,
                token,
                reason,
                ..
            } => {
                let lease = self.live.remove(&token);
                let was_live = lease.is_some_and(|lease| lease.job == job_id);
                let is_over = outcome == Outcome::LeaseOver;
                assert!(
                    was_live != is_over,
                    "rule 3: the token {token} of {job_id} is live: {was_live}, but got {outcome:?}"
                );
                if was_live {
                    *match reason {
                        RequeueReason::Failed(_) => &mut self.counts.failed,
                        RequeueReason::Lost => &mut self.counts.lost,
                        RequeueReason::Stopped => &mut self.counts.stopped,
                    } += 1;
                }
            }
            Command::RenewJobs { jobs, .. } => {
                for (old, new) in jobs {
                    if let Some(original) = self.originals.get(&old) {
                        self.originals.insert(new, *original);
                    }
                    let is_leased = self.live.values().any(|lease| lease.job == old);
                    self.counts.renewed += u32::from(!is_leased);
                }
            }
            Command::OpenUpload { .. }
            | Command::UpdateClusterMap { .. }
            | Command::SetHot { .. }
            | Command::MarkPublished { .. } => {}
        }
    }

    fn is_live(&self, job: JobId, token: LeaseToken) -> bool {
        let lease = self.live.get(&token);
        lease.is_some_and(|lease| lease.job == job && lease.deadline > self.now)
    }

    fn note(&mut self, jobs: impl IntoIterator<Item = Job>) {
        let jobs = jobs.into_iter().map(|job| (job.id, job.original));
        self.originals.extend(jobs);
    }

    fn end_leases_of_unused(&mut self, original: ObjectId) {
        if self.videos.values().any(|used| *used == original) {
            return;
        }
        let originals = &self.originals;
        self.live
            .retain(|_, lease| originals.get(&lease.job) != Some(&original));
    }
}

impl Add for Counts {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            done: self.done + other.done,
            lost: self.lost + other.lost,
            stopped: self.stopped + other.stopped,
            failed: self.failed + other.failed,
            helped: self.helped + other.helped,
            late: self.late + other.late,
            renewed: self.renewed + other.renewed,
        }
    }
}

impl Counts {
    pub fn are_all_above(self, limit: u32) -> bool {
        let Self {
            done,
            lost,
            stopped,
            failed,
            helped,
            late,
            renewed,
        } = self;
        let mut counts = [done, lost, stopped, failed, helped, late, renewed].into_iter();
        counts.all(|count| count > limit)
    }
}
