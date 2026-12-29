use std::{
    collections::BTreeSet,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use openraft::async_runtime::WatchReceiver;
use serde::{Deserialize, Serialize};
use video_env::Env;
use video_types::{
    ChunkId, Command, Entry, InstanceId, Job, JobId, LogPosition, Outcome, Processing, Progress,
    Timestamp, ToolVersion,
};

use super::{RaftMetadata, RaftMetadataError, RaftSettings, RaftStorage};
use crate::State;

/// What a simulation can make a node do wrong, to show that it would notice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mistake {
    /// Never writes its vote to the disk, so a restart forgets it.
    ForgetVote,
    /// Acknowledges a log entry before the disk has synced it.
    AcknowledgeUnsynced,
    /// Says that something does not exist without asking the leader.
    TrustOwnAbsence,
    /// Applies a repeated request again.
    ApplyRepeats,
    /// Leads without comparing its clock with another node's.
    TrustOwnClock,
    /// Lists the live chunks although entries of its log can still commit a video.
    ListTooEarly,
    /// Leaves out of that list what the jobs have made but no version has published yet.
    ListOnlyPublished,
    /// Accepts the result of a job that has a lease, whatever token the result carries.
    AcceptAnyToken,
    /// Counts the tokens of each job by themselves.
    CountTokensPerJob,
    /// Lets no lease reach its deadline.
    LeaseForever,
    /// Renews jobs for its own tools instead of those in the entry.
    RenewWithOwnTool,
    /// Also renews the other jobs of the original, although they have a lease.
    RenewLeased,
    /// Marks events as published before the log has them.
    MarkTooEarly,
    /// Gives a file its first job, whatever its kind is.
    JobForEveryFile,
}

/// Every command that a node has applied, with its outcome. Whoever reads it may empty it.
pub type Applied = Arc<Mutex<Vec<(LogPosition, Entry, Outcome)>>>;

impl Mistake {
    pub const ALL: [Self; 14] = [
        Self::ForgetVote,
        Self::AcknowledgeUnsynced,
        Self::TrustOwnAbsence,
        Self::ApplyRepeats,
        Self::TrustOwnClock,
        Self::ListTooEarly,
        Self::ListOnlyPublished,
        Self::AcceptAnyToken,
        Self::CountTokensPerJob,
        Self::LeaseForever,
        Self::RenewWithOwnTool,
        Self::RenewLeased,
        Self::MarkTooEarly,
        Self::JobForEveryFile,
    ];

    /// Every node does this in the same way, so their states stay the same. Only with
    /// [`RenewWithOwnTool`](Self::RenewWithOwnTool), they differ.
    pub(super) fn plant(self, state: &mut State, entry: &mut Entry, own: &ToolVersion) {
        match self {
            Self::ApplyRepeats => state.forget_answer(entry.request_id),
            Self::AcceptAnyToken => {
                if let Command::CompleteJob { job_id, token, .. } = &mut entry.command
                    && let Some(queued) = state.job(*job_id)
                    && let Some(lease) = queued.state.leases().next()
                {
                    *token = lease.token;
                }
            }
            Self::CountTokensPerJob => {
                if let Command::GrantLease { job_id, .. } = entry.command {
                    state.count_tokens_of(job_id);
                }
            }
            Self::LeaseForever => {
                if let Command::GrantLease { deadline, .. } = &mut entry.command {
                    *deadline = Timestamp::from_millis(u64::MAX);
                }
            }
            Self::RenewWithOwnTool => {
                if let Command::RenewJobs { tool, jobs } = &mut entry.command {
                    let old = jobs.keys().filter_map(|id| state.job(*id));
                    *jobs = old.map(|old| renewed(&old.job, own)).collect();
                    *tool = own.clone();
                }
            }
            Self::RenewLeased => {
                if let Command::RenewJobs { tool, jobs } = &mut entry.command {
                    let originals = jobs.keys().filter_map(|id| state.job(*id));
                    let originals: BTreeSet<_> =
                        originals.map(|queued| queued.job.original).collect();
                    let leased = state.jobs().filter(|queued| {
                        let is_leased = queued.state.leases().next().is_some();
                        is_leased
                            && queued.job.tool != *tool
                            && originals.contains(&queued.job.original)
                    });
                    let leased: Vec<_> = leased.map(|queued| renewed(&queued.job, tool)).collect();
                    for (old, new) in leased {
                        state.end_leases_of(old);
                        jobs.insert(old, new);
                    }
                }
            }
            Self::ForgetVote
            | Self::AcknowledgeUnsynced
            | Self::TrustOwnAbsence
            | Self::TrustOwnClock
            | Self::ListTooEarly
            | Self::ListOnlyPublished
            | Self::MarkTooEarly
            | Self::JobForEveryFile => {}
        }
    }
}

fn renewed(job: &Job, tool: &ToolVersion) -> (JobId, JobId) {
    let new = Job::new(job.original, tool.clone(), job.task.clone());
    (job.id, new.id)
}

/// What a leader that makes [`Mistake::ListOnlyPublished`] knows of.
pub(super) fn published(processing: &Processing) -> Vec<ChunkId> {
    let is_published = match &processing.progress {
        Progress::Unplanned | Progress::Refused(_) => false,
        Progress::Planned(planned) => !planned.versions.is_empty(),
    };
    let chunks = processing.chunks();
    chunks.filter(|_| is_published).collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Members {
    /// Two sets while one instance replaces another.
    pub voters: Vec<BTreeSet<InstanceId>>,
    pub learners: BTreeSet<InstanceId>,
    pub are_committed: bool,
}

/// How a node differs from a real one.
pub struct Watched {
    pub mistake: Option<Mistake>,
    pub applied: Applied,
    /// As if it was built for these tools.
    pub tool: ToolVersion,
}

impl RaftMetadata {
    /// Like [`open`](Self::open), but the node notes what it applies, and makes the mistake from
    /// then on.
    pub async fn open_watched(
        env: Env,
        folder: PathBuf,
        settings: RaftSettings,
        watched: Watched,
    ) -> Result<Self, RaftMetadataError> {
        let Watched {
            mistake,
            applied,
            tool,
        } = watched;
        let mut storage = RaftStorage::open(env.clone(), folder).await?;
        storage.log.disk.mistake = mistake;
        storage.state_machine.disk.mistake = mistake;
        storage.state_machine.history = Some(applied);
        storage.state_machine.tool = tool.clone();
        Self::start(env, settings, storage, tool).await
    }

    pub fn state(&self) -> State {
        self.state.read(State::clone)
    }

    pub fn leads(&self) -> bool {
        self.raft.is_leader()
    }

    pub fn instance_id(&self) -> InstanceId {
        self.instance_id
    }

    /// The members of the group, as far as this node knows.
    pub fn members(&self) -> Members {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let newest = &metrics.membership_config;
        Members {
            voters: newest.get_joint_config().clone(),
            learners: newest.membership().non_write_voter_ids().collect(),
            are_committed: newest.log_id() == metrics.committed_membership_config.log_id(),
        }
    }
}
