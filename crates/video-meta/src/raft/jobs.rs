//! Hands out the jobs of the queue. Every lease is in the log. What the workers say in between is
//! only in the memory of the leader.

use std::{collections::BTreeSet, error::Error, time::Duration};

use openraft::ReadPolicy;
use tracing::{debug, info, warn};
use video_types::{
    Command, JobId, JobOutput, JobReport, JobResult, Jobs, LeaseToken, LeasedJob, MOST_JOBS,
    Outcome, Reply, ReportAnswer, RequestId, RequeueReason, Timestamp, ToolVersion, WorkerId,
};

use super::{RaftMetadata, RaftMetadataError, RemoteGroup, leases::Asking, metadata::ANSWER_TIME};
use crate::State;

const EVERY: Duration = Duration::from_secs(1);
/// How long a job waits after its first failure, its second and any later one.
const RETRY_AFTER: [Duration; 3] = [
    Duration::from_secs(10),
    Duration::from_secs(60),
    Duration::from_secs(5 * 60),
];

fn wait_after(failures: u32) -> Duration {
    let earlier = usize::try_from(failures).unwrap_or(usize::MAX);
    let [.., longest] = RETRY_AFTER;
    RETRY_AFTER.get(earlier).copied().unwrap_or(longest)
}

impl RaftMetadata {
    /// While this node leads, ends the leases of workers that are gone, and those past their
    /// deadline. It can be dropped at any time.
    pub async fn end_lost_leases(&self) -> ! {
        loop {
            self.env.clock.sleep(EVERY).await;
            if let Err(error) = self.end_leases().await {
                let error = &error as &dyn Error;
                debug!(error, "cannot end a lease yet");
            }
        }
    }

    async fn end_leases(&self) -> Result<(), RaftMetadataError> {
        let Ok(term) = self.leading_term() else {
            return Ok(());
        };
        let (silent, leased) = self.state.read(|state| {
            let silent = self.leases.silent(term, state, &*self.env.clock);
            let leased = state.jobs().flat_map(|queued| {
                let leases = queued.state.leases();
                leases.map(|lease| (queued.job.id, lease))
            });
            (silent, leased.collect::<Vec<_>>())
        });
        if leased.is_empty() {
            return Ok(());
        }
        let now = self.confirmed_time().await?;
        let now = now.max(self.state.read(State::now));
        for (job_id, lease) in leased {
            let reason = if silent.contains(&lease.token) {
                RequeueReason::Lost
            } else if lease.deadline <= now {
                RequeueReason::Failed("no worker finished it in time".into())
            } else {
                continue;
            };
            let (token, worker) = (lease.token, lease.worker);
            warn!(job = %job_id, %token, %worker, ?reason, "ending the lease of a worker");
            let request_id = RequestId::from_bytes(self.env.random_bytes());
            self.requeue(request_id, job_id, token, reason).await?;
        }
        Ok(())
    }

    async fn requeue(
        &self,
        request_id: RequestId,
        job_id: JobId,
        token: LeaseToken,
        reason: RequeueReason,
    ) -> Result<Outcome, RaftMetadataError> {
        let wait = match reason {
            RequeueReason::Failed(_) => {
                let queued = |state: &State| state.job(job_id).map(|queued| queued.failures);
                wait_after(self.state.read(queued).unwrap_or_default())
            }
            RequeueReason::Lost | RequeueReason::Stopped => Duration::ZERO,
        };
        let requeue = |now: Timestamp| Command::RequeueJob {
            job_id,
            token,
            reason,
            not_before: now.saturating_add(wait),
        };
        self.write(request_id, requeue).await
    }

    /// Returns the term in which this node leads, once its state has every lease that was granted
    /// before. A worker would otherwise stop a job whose lease this node has not heard of.
    async fn catch_up(&self) -> Result<u64, RaftMetadataError> {
        let confirmed = self.raft.ensure_linearizable(ReadPolicy::ReadIndex);
        self.env.timeout(ANSWER_TIME, confirmed).await??;
        self.leading_term()
    }

    async fn keep_leases(
        &self,
        worker: WorkerId,
        tool: ToolVersion,
        tokens: BTreeSet<LeaseToken>,
    ) -> Result<BTreeSet<LeaseToken>, RaftMetadataError> {
        let term = self.catch_up().await?;
        let (live, over) = self.state.read(|state| {
            tokens.into_iter().partition(|token| {
                let queued = state.leased(*token);
                queued.is_some_and(|(_, lease)| lease.worker == worker)
            })
        });
        self.leases
            .heard(term, worker, tool, &live, &*self.env.clock);
        Ok(over)
    }

    async fn ask(
        &self,
        request_id: RequestId,
        worker: WorkerId,
        tool: ToolVersion,
    ) -> Result<Option<LeasedJob>, RaftMetadataError> {
        let term = self.catch_up().await?;
        // If the last leader died before it could answer, the worker has a lease already.
        let outcome = match self.state.read(|state| state.answer(request_id).cloned()) {
            Some(outcome) => outcome,
            None => {
                let now = self.confirmed_time().await?;
                let reserved = self.state.read(|state| {
                    let asking = Asking {
                        worker,
                        tool: &tool,
                        now: now.max(state.now()),
                    };
                    self.leases.reserve(term, state, &asking, &*self.env.clock)
                });
                let Some(reserved) = reserved else {
                    return Ok(None);
                };
                let grant = |now: Timestamp| Command::GrantLease {
                    job_id: reserved.job_id,
                    worker,
                    deadline: now.saturating_add(self.upload_lifetime),
                };
                let outcome = self.write(request_id, grant).await?;
                if let Outcome::LeaseGranted(token) = outcome {
                    self.leases.granted(term, token, &*self.env.clock);
                }
                outcome
            }
        };
        let Outcome::LeaseGranted(token) = outcome else {
            return Ok(None);
        };
        // An earlier attempt may have led to another job than the one that was chosen just now.
        let leased = self.state.read(|state| {
            let (queued, _) = state.leased(token)?;
            Some(LeasedJob {
                job: queued.job.clone(),
                token,
                original: state.original(queued.job.original)?.clone(),
                lasts: self.upload_lifetime,
            })
        });
        if let Some(LeasedJob { job, .. }) = &leased {
            info!(job = %job.id, task = ?job.task, %token, %worker, "a worker has a job");
        }
        Ok(leased)
    }

    async fn report(
        &self,
        request_id: RequestId,
        report: JobReport,
    ) -> Result<ReportAnswer, RaftMetadataError> {
        let term = self.catch_up().await?;
        let JobReport {
            job_id,
            token,
            result,
        } = report;
        let job = self
            .state
            .read(|state| state.job(job_id).map(|queued| queued.job.clone()));
        let outcome = match result {
            JobResult::Done(output) => {
                let next_jobs = match (&output, &job) {
                    (JobOutput::Planned(plan), Some(job)) if plan.job_count() <= MOST_JOBS => {
                        plan.jobs(job.original, &job.tool)
                    }
                    // `apply` refuses a plan without its jobs.
                    (
                        JobOutput::Planned(_) | JobOutput::Refused(_) | JobOutput::Encoded(_),
                        Some(_) | None,
                    ) => Vec::new(),
                };
                let complete = |_| Command::CompleteJob {
                    job_id,
                    token,
                    output,
                    next_jobs,
                };
                self.write(request_id, complete).await?
            }
            JobResult::Failed(reason) => {
                let reason = RequeueReason::Failed(reason);
                self.requeue(request_id, job_id, token, reason).await?
            }
            JobResult::Stopped => {
                let reason = RequeueReason::Stopped;
                self.requeue(request_id, job_id, token, reason).await?
            }
        };
        info!(job = %job_id, %token, ?outcome, "a worker has reported a job");
        match outcome {
            Outcome::JobCompleted => {
                if let Some(job) = job {
                    self.leases.finished(term, token, &job, &*self.env.clock);
                }
                Ok(ReportAnswer::Accepted)
            }
            Outcome::JobRequeued | Outcome::JobFailed => Ok(ReportAnswer::Accepted),
            Outcome::LeaseOver => Ok(ReportAnswer::LeaseOver),
            Outcome::OutputRefused => Ok(ReportAnswer::OutputRefused),
            Outcome::UploadOpened(_)
            | Outcome::VideoCommitted(_)
            | Outcome::NoSuchUpload
            | Outcome::VideoDeleted(_)
            | Outcome::NoSuchVideo
            | Outcome::ClusterMapUpdated(_)
            | Outcome::WrongEpoch(_)
            | Outcome::ProcessingStarted
            | Outcome::JobsRenewed
            | Outcome::LeaseGranted(_)
            | Outcome::LeaseRefused
            | Outcome::HeatSet
            | Outcome::OutdatedWindow
            | Outcome::HotListFull
            | Outcome::WindowAhead
            | Outcome::EventsMarked => Err(RaftMetadataError::OtherRequest),
        }
    }
}

impl Jobs for RaftMetadata {
    fn keep_leases(
        &self,
        worker: WorkerId,
        tool: ToolVersion,
        tokens: BTreeSet<LeaseToken>,
    ) -> Reply<'_, BTreeSet<LeaseToken>> {
        Box::pin(async move { Ok(self.keep_leases(worker, tool, tokens).await?) })
    }

    fn ask(
        &self,
        request_id: RequestId,
        worker: WorkerId,
        tool: ToolVersion,
    ) -> Reply<'_, Option<LeasedJob>> {
        Box::pin(async move { Ok(self.ask(request_id, worker, tool).await?) })
    }

    fn report(&self, request_id: RequestId, report: JobReport) -> Reply<'_, ReportAnswer> {
        Box::pin(async move { Ok(self.report(request_id, report).await?) })
    }
}

/// For a worker on a node that keeps no metadata.
impl Jobs for RemoteGroup {
    fn keep_leases(
        &self,
        worker: WorkerId,
        tool: ToolVersion,
        tokens: BTreeSet<LeaseToken>,
    ) -> Reply<'_, BTreeSet<LeaseToken>> {
        Box::pin(async move {
            let ask = |node| Jobs::keep_leases(node, worker, tool.clone(), tokens.clone());
            let (_, over) = self.ask(self.leader_first(), ask, |_| true).await?;
            Ok(over)
        })
    }

    fn ask(
        &self,
        request_id: RequestId,
        worker: WorkerId,
        tool: ToolVersion,
    ) -> Reply<'_, Option<LeasedJob>> {
        Box::pin(async move {
            let ask = |node| Jobs::ask(node, request_id, worker, tool.clone());
            let (_, leased) = self.ask(self.leader_first(), ask, |_| true).await?;
            Ok(leased)
        })
    }

    fn report(&self, request_id: RequestId, report: JobReport) -> Reply<'_, ReportAnswer> {
        Box::pin(async move {
            let ask = |node| Jobs::report(node, request_id, report.clone());
            let (_, answer) = self.ask(self.leader_first(), ask, |_| true).await?;
            Ok(answer)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_job_waits_longer_after_each_failure() {
        let seconds = [0, 1, 2, 3].map(|failures| wait_after(failures).as_secs());
        assert_eq!(seconds, [10, 60, 300, 300]);
    }
}
