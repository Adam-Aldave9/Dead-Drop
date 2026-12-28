use std::{
    collections::BTreeMap,
    error::Error,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{StreamExt, stream::FuturesUnordered};
use openraft::{
    Config, ConfigError, Raft, ReadPolicy, SnapshotPolicy,
    async_runtime::WatchReceiver,
    errors::{ClientWriteError, Fatal, ForwardToLeader, LinearizableReadError, RaftError},
};
use tracing::info;
use video_env::{Env, TimedOut};
use video_rpc::{InvalidAddress, RemoteRaft};
use video_types::{
    Change, Command, CommandSet, Entry, GarbageLimits, InstanceId, LiveList, Metadata, NodeId,
    Outcome, Processing, Reply, RequestId, StoreError, Timestamp, ToolVersion, Upload, UploadId,
    Video, VideoId,
};

#[cfg(feature = "sim")]
use super::Mistake;
use super::{
    RaftStorage, RaftStorageError, Runtime, StateMachine, TypeConfig,
    attendance::{Attendance, SilenceLimits},
    clocks::Clocks,
    group::FOUNDER,
    leases::Leases,
    network::Network,
    sightings::Sightings,
};
use crate::State;

/// Other nodes wait 10 s for an answer. A leader that has reached no majority for half of that
/// has most likely been replaced, so its caller should look for the new one.
pub(super) const ANSWER_TIME: Duration = Duration::from_secs(5);
const CLOCK_TIME: Duration = Duration::from_secs(2);

pub struct RaftSettings {
    pub node_id: NodeId,
    /// The gRPC address of every metadata node, including this one.
    pub nodes: BTreeMap<NodeId, String>,
    /// How many log entries go by between two snapshots.
    pub snapshot_every: u64,
    pub silence: SilenceLimits,
    pub garbage: GarbageLimits,
}

impl RaftSettings {
    fn config(&self) -> Result<Config, ConfigError> {
        let config = Config {
            cluster_name: "video-store".into(),
            heartbeat_interval: 100,
            election_timeout_min: 500,
            election_timeout_max: 1_000,
            enable_pre_vote: Some(true),
            // Otherwise a former leader that comes back starts an election at once, without a
            // pre-vote, and often replaces a leader that works.
            enable_leader_restore: Some(false),
            max_payload_entries: 32,
            // Enough for the largest snapshot at 5 MB/s.
            install_snapshot_timeout: 300_000,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(self.snapshot_every),
            max_in_snapshot_log_to_keep: self.snapshot_every / 5,
            ..Config::default()
        };
        config.validate()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RaftMetadataError {
    #[error(transparent)]
    Storage(#[from] RaftStorageError),
    #[error("the Raft settings are not valid")]
    Settings(#[from] ConfigError),
    #[error("the metadata nodes need a node {FOUNDER}, because that one creates the group")]
    NoFounder,
    #[error(transparent)]
    Address(#[from] InvalidAddress),
    #[error("Raft has stopped")]
    Stopped(#[from] Fatal<TypeConfig>),
    /// A change may still happen after this, so repeat it with the same request ID.
    #[error("this node does not lead the metadata group")]
    NotLeader { leader: Option<NodeId> },
    /// The same holds here.
    #[error("the metadata group did not answer in time")]
    TooSlow(#[from] TimedOut),
    #[error("this node leads the metadata group, but it reaches no majority")]
    NoMajority,
    #[error("no other metadata node's clock is within 5 hours of this node's")]
    ClockUnconfirmed,
    #[error("other changes to the cluster map came first each time")]
    MapKeepsChanging,
    #[error("a metadata node still runs an older version, which does not know this change")]
    OldNode,
    #[error("the metadata group refused the request")]
    Refused(#[source] Box<dyn Error + Send + Sync>),
    #[error("the change has no outcome")]
    NoOutcome,
    #[error("another request had the same ID")]
    OtherRequest,
}

impl<E: Into<Self>> From<RaftError<TypeConfig, E>> for RaftMetadataError {
    fn from(error: RaftError<TypeConfig, E>) -> Self {
        match error {
            RaftError::Fatal(error) => Self::Stopped(error),
            RaftError::APIError(error) => error.into(),
        }
    }
}

impl From<ForwardToLeader<TypeConfig>> for RaftMetadataError {
    fn from(error: ForwardToLeader<TypeConfig>) -> Self {
        Self::NotLeader {
            leader: error.leader_node.map(|leader| leader.node_id),
        }
    }
}

impl From<ClientWriteError<TypeConfig>> for RaftMetadataError {
    fn from(error: ClientWriteError<TypeConfig>) -> Self {
        match error {
            ClientWriteError::ForwardToLeader(error)
            | ClientWriteError::LogEntryDiscarded(error) => error.into(),
            ClientWriteError::ChangeMembershipError(_)
            | ClientWriteError::PreconditionFailed(_) => Self::Refused(error.into()),
        }
    }
}

impl From<LinearizableReadError<TypeConfig>> for RaftMetadataError {
    fn from(error: LinearizableReadError<TypeConfig>) -> Self {
        match error {
            LinearizableReadError::ForwardToLeader(error) => error.into(),
            LinearizableReadError::QuorumNotEnough(_) => Self::NoMajority,
        }
    }
}

impl From<RaftMetadataError> for StoreError {
    fn from(error: RaftMetadataError) -> Self {
        match error {
            // A node whose Raft has stopped is about to exit, and the others go on.
            RaftMetadataError::Stopped(_)
            | RaftMetadataError::NotLeader { .. }
            | RaftMetadataError::TooSlow(_)
            | RaftMetadataError::NoMajority
            | RaftMetadataError::ClockUnconfirmed
            | RaftMetadataError::MapKeepsChanging
            | RaftMetadataError::OldNode => Self::Unavailable(error.into()),
            RaftMetadataError::Storage(_)
            | RaftMetadataError::Settings(_)
            | RaftMetadataError::NoFounder
            | RaftMetadataError::Address(_)
            | RaftMetadataError::Refused(_)
            | RaftMetadataError::NoOutcome
            | RaftMetadataError::OtherRequest => Self::Failed(error.into()),
        }
    }
}

/// The metadata that this node shares with the rest of its Raft group.
///
/// Only the leader accepts changes, and only the leader can say that something does not exist.
/// Every node can show what it has. [`GroupMetadata`](super::GroupMetadata) asks the leader for
/// the rest.
pub struct RaftMetadata {
    pub(super) env: Env,
    pub(super) node_id: NodeId,
    pub(super) instance_id: InstanceId,
    pub(super) nodes: BTreeMap<NodeId, String>,
    pub(super) raft: Raft<TypeConfig, StateMachine>,
    pub(super) state: StateMachine,
    others: Vec<(NodeId, RemoteRaft)>,
    pub(super) clocks: Clocks,
    pub(super) attendance: Attendance,
    pub(super) sightings: Sightings,
    pub(super) leases: Leases,
    /// The list of live chunks that this node has built last.
    pub(super) last_list: Mutex<Option<LiveList>>,
    pub(super) upload_lifetime: Duration,
    /// What this node gives new jobs to.
    pub(super) tool: ToolVersion,
}

impl RaftMetadata {
    /// Reads or creates `raft.redb` in `folder`. The caller holds the lock on that folder.
    pub async fn open(
        env: Env,
        folder: PathBuf,
        settings: RaftSettings,
    ) -> Result<Self, RaftMetadataError> {
        let storage = RaftStorage::open(env.clone(), folder).await?;
        Self::start(env, settings, storage, ToolVersion::current()).await
    }

    pub(super) async fn start(
        env: Env,
        settings: RaftSettings,
        storage: RaftStorage,
        tool: ToolVersion,
    ) -> Result<Self, RaftMetadataError> {
        let config = Arc::new(settings.config()?);
        if !settings.nodes.contains_key(&FOUNDER) {
            return Err(RaftMetadataError::NoFounder);
        }
        let RaftStorage {
            instance_id,
            log,
            state_machine: state,
        } = storage;
        let others = settings.nodes.iter();
        let others = others
            .filter(|(node_id, _)| **node_id != settings.node_id)
            .map(|(node_id, address)| Ok((*node_id, RemoteRaft::new(env.clone(), address)?)))
            .collect::<Result<_, InvalidAddress>>()?;
        let network = Network::new(env.clone());
        let seed = u64::from_le_bytes(env.random_bytes());
        let raft = Raft::new(instance_id, config, network, log, state.clone());
        let raft = Runtime::scope(seed, raft)
            .await
            .map_err(|error| match error {
                RaftError::Fatal(error) => RaftMetadataError::Stopped(error),
                RaftError::APIError(error) => RaftMetadataError::Settings(error),
            })?;
        let RaftSettings {
            node_id,
            nodes,
            silence,
            garbage,
            ..
        } = settings;
        info!(%node_id, %instance_id, "metadata opened");
        Ok(Self {
            env,
            node_id,
            instance_id,
            nodes,
            raft,
            state,
            others,
            clocks: Clocks::default(),
            attendance: Attendance::new(silence),
            sightings: Sightings::default(),
            leases: Leases::new(silence),
            last_list: Mutex::default(),
            upload_lifetime: garbage.upload(),
            tool,
        })
    }

    /// Completes once Raft has stopped, and says why. After a disk error it never runs again, so
    /// the node must exit.
    pub async fn stopped(&self) -> RaftMetadataError {
        let mut metrics = self.raft.metrics();
        loop {
            if let Err(reason) = metrics.borrow_watched().running_state.clone() {
                return reason.into();
            }
            if metrics.changed().await.is_err() {
                return Fatal::Stopped.into();
            }
        }
    }

    pub async fn shutdown(&self) {
        // This only fails if Raft panicked, and then it has stopped as well.
        let _ = self.raft.shutdown().await;
    }

    /// `command` is given the time of the entry.
    pub(super) async fn write(
        &self,
        request_id: RequestId,
        command: impl FnOnce(Timestamp) -> Command,
    ) -> Result<Outcome, RaftMetadataError> {
        let now = self.confirmed_time().await?;
        let now = now.max(self.state.read(State::now));
        let entry = Entry {
            request_id,
            proposed_at: now,
            command: command(now),
        };
        let written = self.env.timeout(ANSWER_TIME, self.raft.client_write(entry));
        written.await??.data.ok_or(RaftMetadataError::NoOutcome)
    }

    pub(super) async fn video(&self, id: VideoId) -> Result<Option<Arc<Video>>, RaftMetadataError> {
        self.find(|state| state.video(id)).await
    }

    pub(super) async fn upload(&self, id: UploadId) -> Result<Option<Upload>, RaftMetadataError> {
        let now = self.env.clock.now();
        if let Some(found) = self.state.read(|state| state.upload(id, now)) {
            return Ok(Some(found));
        }
        // By a wrong clock, every upload would have expired.
        let now = self.confirmed_time().await?;
        self.find(|state| state.upload(id, now)).await
    }

    pub(super) async fn processing(
        &self,
        id: VideoId,
    ) -> Result<Option<Arc<Processing>>, RaftMetadataError> {
        self.find(|state| state.processing(id)).await
    }

    /// Whether every metadata node can read these commands. One that cannot would stop.
    pub(super) fn all_know(&self, commands: CommandSet) -> bool {
        self.state.read(|state| {
            let nodes = &state.cluster_map().nodes;
            let mut known = self.nodes.keys().map(|node_id| nodes.get(node_id));
            known.all(|node| node.is_some_and(|node| node.commands >= commands))
        })
    }

    /// The term in which this node leads.
    pub(super) fn leading_term(&self) -> Result<u64, RaftMetadataError> {
        if let Err(stopped) = &self.raft.metrics().borrow_watched().running_state {
            return Err(stopped.clone().into());
        }
        Ok(self.raft.as_leader()?.leader_id().term)
    }

    /// Only an instance that votes. A lost disk and the one that replaces it have the same number.
    pub(super) fn instance_of(&self, node_id: NodeId) -> Option<InstanceId> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let members = &metrics.membership_config;
        let mut newest_voters = members.get_joint_config().last()?.iter().copied();
        newest_voters.find(|voter| {
            let member = members.get_node(voter);
            member.is_some_and(|member| member.node_id == node_id)
        })
    }

    /// The time, if this node leads and its clock is close to another metadata node's. A leader
    /// with a wrong clock would end every upload early, also under later leaders.
    ///
    /// It hears the other clocks when the nodes check in. Until then, it asks for them.
    pub(super) async fn confirmed_time(&self) -> Result<Timestamp, RaftMetadataError> {
        let term = self.leading_term()?;
        let clock = &*self.env.clock;
        if self.others.is_empty() {
            return Ok(clock.now());
        }
        #[cfg(feature = "sim")]
        if self.state.disk.mistake == Some(Mistake::TrustOwnClock) {
            return Ok(clock.now());
        }
        if let Some(now) = self.clocks.confirmed(term, clock) {
            return Ok(now);
        }
        let others = self.others.iter();
        let asked =
            others.map(|(node_id, raft)| async { (*node_id, raft.identify(CLOCK_TIME).await) });
        let mut answers = asked.collect::<FuturesUnordered<_>>();
        while let Some((node_id, answer)) = answers.next().await {
            let Ok(identity) = answer else { continue };
            if identity.node_id == node_id {
                self.clocks.record(term, node_id, identity.time, clock);
            }
            if let Some(now) = self.clocks.confirmed(term, clock) {
                return Ok(now);
            }
        }
        Err(RaftMetadataError::ClockUnconfirmed)
    }

    /// Looks again as the leader before it answers `None`, because this node may be behind.
    async fn find<T>(
        &self,
        look: impl Fn(&State) -> Option<T>,
    ) -> Result<Option<T>, RaftMetadataError> {
        if let Some(found) = self.state.read(&look) {
            return Ok(Some(found));
        }
        #[cfg(feature = "sim")]
        if self.state.disk.mistake == Some(Mistake::TrustOwnAbsence) {
            return Ok(None);
        }
        let confirmed = self.raft.ensure_linearizable(ReadPolicy::ReadIndex);
        self.env.timeout(ANSWER_TIME, confirmed).await??;
        Ok(self.state.read(&look))
    }
}

impl Metadata for RaftMetadata {
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome> {
        Box::pin(async move { Ok(self.propose(request_id, change).await?) })
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        Box::pin(async move { Ok(self.video(id).await?) })
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        Box::pin(async move { Ok(self.state.read(State::videos)) })
    }

    fn processing(&self, id: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        Box::pin(async move { Ok(self.processing(id).await?) })
    }

    fn upload(&self, id: UploadId) -> Reply<'_, Option<Upload>> {
        Box::pin(async move { Ok(self.upload(id).await?) })
    }
}
