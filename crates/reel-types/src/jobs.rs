use std::{collections::BTreeSet, time::Duration};

use crate::{Job, JobId, JobOutput, LeaseToken, Object, Reply, RequestId, ToolVersion, WorkerId};

/// Hands out jobs to workers. Only the leader of the metadata group can.
pub trait Jobs: Send + Sync {
    /// Keeps these leases alive, and the worker on the list of workers. One that does not repeat
    /// this for a while loses both. Returns the leases that are over, whose jobs it should stop.
    fn keep_leases(
        &self,
        worker: WorkerId,
        tool: ToolVersion,
        tokens: BTreeSet<LeaseToken>,
    ) -> Reply<'_, BTreeSet<LeaseToken>>;

    /// Leases a job that these tools can do. If the answer was lost, the same request gets the same
    /// lease again. After `None`, only a new request can get one.
    fn ask(
        &self,
        request_id: RequestId,
        worker: WorkerId,
        tool: ToolVersion,
    ) -> Reply<'_, Option<LeasedJob>>;

    /// Ends a lease.
    fn report(&self, request_id: RequestId, report: JobReport) -> Reply<'_, ReportAnswer>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeasedJob {
    pub job: Job,
    pub token: LeaseToken,
    pub original: Object,
    /// The lease is over after this long, even if the worker keeps it alive.
    pub lasts: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobReport {
    pub job_id: JobId,
    pub token: LeaseToken,
    pub result: JobResult,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobResult {
    /// Every chunk of the output is safely stored.
    Done(JobOutput),
    /// The reason, for the page. Another try may work.
    Failed(String),
    /// The worker is shutting down.
    Stopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportAnswer {
    Accepted,
    /// The lease had ended before, so the report changed nothing.
    LeaseOver,
    /// The output does not fit the job. The lease goes on.
    OutputRefused,
}
