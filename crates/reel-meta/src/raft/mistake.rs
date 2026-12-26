use std::{
    collections::BTreeSet,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use openraft::async_runtime::WatchReceiver;
use reel_env::Env;
use reel_types::{
    ChunkId, Command, Entry, InstanceId, LogPosition, Outcome, Processing, Progress, Timestamp,
};
use serde::{Deserialize, Serialize};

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
}

/// Every command that a node has applied, with its outcome. Whoever reads it may empty it.
pub type Applied = Arc<Mutex<Vec<(LogPosition, Entry, Outcome)>>>;

impl Mistake {
    pub const ALL: [Self; 10] = [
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
    ];

    /// Every node does this in the same way, so their states stay the same.
    pub(super) fn plant(self, state: &mut State, entry: &mut Entry) {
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
            Self::ForgetVote
            | Self::AcknowledgeUnsynced
            | Self::TrustOwnAbsence
            | Self::TrustOwnClock
            | Self::ListTooEarly
            | Self::ListOnlyPublished => {}
        }
    }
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

impl RaftMetadata {
    /// Like [`open`](Self::open), but the node notes what it applies, and makes this mistake from
    /// then on.
    pub async fn open_watched(
        env: Env,
        folder: PathBuf,
        settings: RaftSettings,
        mistake: Option<Mistake>,
        applied: Applied,
    ) -> Result<Self, RaftMetadataError> {
        let mut storage = RaftStorage::open(env.clone(), folder).await?;
        storage.log.disk.mistake = mistake;
        storage.state_machine.disk.mistake = mistake;
        storage.state_machine.history = Some(applied);
        Self::start(env, settings, storage).await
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
