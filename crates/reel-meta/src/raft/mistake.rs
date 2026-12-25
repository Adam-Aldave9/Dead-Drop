use std::{collections::BTreeSet, path::PathBuf};

use openraft::async_runtime::WatchReceiver;
use reel_env::Env;
use reel_types::InstanceId;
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
}

impl Mistake {
    pub const ALL: [Self; 6] = [
        Self::ForgetVote,
        Self::AcknowledgeUnsynced,
        Self::TrustOwnAbsence,
        Self::ApplyRepeats,
        Self::TrustOwnClock,
        Self::ListTooEarly,
    ];
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Members {
    /// Two sets while one instance replaces another.
    pub voters: Vec<BTreeSet<InstanceId>>,
    pub learners: BTreeSet<InstanceId>,
    pub are_committed: bool,
}

impl RaftMetadata {
    /// Like [`open`](Self::open), but the node makes this mistake from then on.
    pub async fn open_with_mistake(
        env: Env,
        folder: PathBuf,
        settings: RaftSettings,
        mistake: Mistake,
    ) -> Result<Self, RaftMetadataError> {
        let mut storage = RaftStorage::open(env.clone(), folder).await?;
        storage.log.disk.mistake = Some(mistake);
        storage.state_machine.disk.mistake = Some(mistake);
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
