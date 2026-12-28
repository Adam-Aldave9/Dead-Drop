use std::{error::Error, time::Duration};

use futures_util::{StreamExt, stream::FuturesUnordered};
use openraft::ReadPolicy;
use tracing::{debug, info, warn};
use video_env::Env;
use video_rpc::{CheckIns, KnownMap};
use video_types::{
    CheckIn, CheckInAnswer, Cluster, Command, CommandSet, Counters, Epoch, FailureDomain,
    MapChange, News, Node, NodeId, NodeState, Outcome, Reply, RequestId, StoreError,
    api::ClusterStatus,
};

use super::{GroupMetadata, RaftMetadata, RaftMetadataError, attendance, publisher};

const EVERY: Duration = Duration::from_secs(1);
/// Between two check-ins of a node that keeps hearing of a newer map but cannot get it.
const AT_LEAST: Duration = Duration::from_millis(100);
/// Short, so that a node soon turns to the next leader when one vanishes.
const ANSWER_TIME: Duration = Duration::from_secs(2);
/// If the leader takes longer than this, the other nodes are asked as well.
const PATIENCE: Duration = Duration::from_millis(500);
/// The cluster panel asks once a second.
pub(super) const STATUS_TIME: Duration = Duration::from_secs(1);
/// How often the leader tries to change the map while other changes come first.
const ATTEMPTS: usize = 5;

/// What a node says about itself when it checks in.
#[derive(Clone)]
pub struct Profile {
    /// Where the other nodes reach it, as a host and a port.
    pub address: String,
    /// The most bytes of chunks that it keeps.
    pub capacity: u64,
    pub failure_domain: FailureDomain,
}

impl RaftMetadata {
    /// Puts a new node on the map, and a known one that was Down or has another address or
    /// capacity than before.
    async fn register(&self, check_in: CheckIn) -> Result<CheckInAnswer, RaftMetadataError> {
        let term = self.leading_term()?;
        let (node_id, epoch) = (check_in.node_id, check_in.epoch);
        let instance = check_in.node.instance_id;
        self.sightings.record(term, &check_in, &*self.env.clock);
        for attempt in 0..=ATTEMPTS {
            let map = self.state.read(|state| state.cluster_map().clone());
            let known = map.nodes.get(&node_id);
            if let Some(known) = known
                && known.instance_id != instance
                && !self.has_replaced(term, node_id, known.instance_id, instance)
            {
                return Ok(CheckInAnswer::NumberTaken(known.instance_id));
            }
            if attempt == 0 {
                // This comes before any entry, because it may be what confirms this node's clock.
                self.note(term, &check_in);
            }
            if known == Some(&check_in.node) {
                return Ok(CheckInAnswer::Accepted(self.news(epoch).await?));
            }
            let node = check_in.node.clone();
            let update = |_| Command::UpdateClusterMap {
                epoch: map.epoch,
                change: MapChange::SetNode { node_id, node },
            };
            // Each attempt is based on another map, so it is a new request.
            let request_id = RequestId::from_bytes(self.env.random_bytes());
            if let Outcome::ClusterMapUpdated(epoch) = self.write(request_id, update).await? {
                info!(%node_id, %epoch, "the cluster map has changed");
            }
        }
        Err(RaftMetadataError::MapKeepsChanging)
    }

    /// Another node may lead by now and know of newer changes, so this needs a majority. It does not
    /// rely on a lease, because a node that has just started deletes chunks by this map. `epoch` is
    /// that of the newest map that the asking node has.
    async fn news(&self, epoch: Epoch) -> Result<News, RaftMetadataError> {
        self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await?;
        let term = self.leading_term()?;
        let (map, last_video_change, hot) = self.state.read(|state| {
            let map = state.cluster_map().clone();
            (map, state.last_video_change(), state.hot_list())
        });
        let clock = &*self.env.clock;
        Ok(News {
            suspects: self.attendance.suspects(term, self.node_id, &map, clock),
            newer_map: (map.epoch > epoch).then_some(map),
            last_video_change,
            hot,
        })
    }

    fn note(&self, term: u64, check_in: &CheckIn) {
        let node_id = check_in.node_id;
        let clock = &*self.env.clock;
        if node_id != self.node_id && self.nodes.contains_key(&node_id) {
            self.clocks.record(term, node_id, check_in.time, clock);
        }
        self.attendance.record(term, check_in, clock);
    }

    /// Only the leader hears from the other nodes. It still counts as one after it has lost them,
    /// but by then another may lead.
    async fn status(&self) -> Result<ClusterStatus, RaftMetadataError> {
        self.raft.ensure_linearizable(ReadPolicy::LeaseRead).await?;
        let term = self.leading_term()?;
        let clock = &*self.env.clock;
        let (map, hot, workers, outbox) = self.state.read(|state| {
            let (map, hot) = (state.cluster_map().clone(), state.hot_list());
            let workers = self.leases.workers(term, state, clock);
            let outbox = publisher::status(state.outbox(), clock.now());
            (map, hot, workers, outbox)
        });
        Ok(ClusterStatus {
            workers,
            outbox,
            hot_videos: self.attendance.missing_extra(term, &map, &hot, clock),
            ..self.attendance.status(term, self.node_id, &map, clock)
        })
    }

    /// Asks another node to lead if this one's clock is wrong, as far as the others can tell.
    /// openraft asks only once and does not say whether it worked, so call this again and again.
    async fn hand_over_if_clock_is_wrong(&self) -> Result<(), RaftMetadataError> {
        let Err(unconfirmed @ RaftMetadataError::ClockUnconfirmed) = self.confirmed_time().await
        else {
            return Ok(());
        };
        let successor = self
            .clocks
            .successor(self.leading_term()?, &*self.env.clock);
        if let Some(instance) = successor.and_then(|node_id| self.instance_of(node_id)) {
            self.raft.trigger().transfer_leader(instance).await?;
        }
        Err(unconfirmed)
    }
}

impl CheckIns for RaftMetadata {
    fn check_in(&self, check_in: CheckIn) -> Reply<'_, CheckInAnswer> {
        Box::pin(async move { Ok(self.register(check_in).await?) })
    }

    fn news(&self, epoch: Epoch) -> Reply<'_, News> {
        Box::pin(async move { Ok(self.news(epoch).await?) })
    }

    fn status(&self) -> Reply<'_, ClusterStatus> {
        Box::pin(async move { Ok(self.status().await?) })
    }
}

impl Cluster for GroupMetadata {
    fn status(&self) -> Reply<'_, ClusterStatus> {
        Box::pin(async move {
            let asked = async {
                let status = self.local.status().await;
                self.or_ask_leader(status, |leader| leader.status()).await
            };
            match self.local.env.timeout(STATUS_TIME, asked).await {
                Ok(Ok(status)) => return Ok(status),
                Ok(Err(error)) => debug!(error = &error as &dyn Error, "no leader answered"),
                Err(error) => debug!(%error, "the leader did not answer"),
            }
            let state = &self.local.state;
            Ok(state.read(|state| attendance::without_leader(state.cluster_map())))
        })
    }
}

impl GroupMetadata {
    /// Checks in with the leader once a second, which puts this node on the cluster map and
    /// brings the newest one. It can be dropped at any time.
    pub async fn keep_checking_in(
        &self,
        profile: Profile,
        map: &KnownMap,
        counters: impl Fn() -> Counters,
    ) -> ! {
        let node = Node {
            instance_id: self.local.instance_id,
            address: profile.address,
            capacity: profile.capacity,
            failure_domain: profile.failure_domain,
            state: NodeState::Up,
            commands: CommandSet::NEWEST,
        };
        let env = &self.local.env;
        let mut last_trouble = Trouble::default();
        loop {
            map.learn(self.local.state.read(|state| state.cluster_map().clone()));
            let check_in = CheckIn {
                node_id: self.local.node_id,
                node: node.clone(),
                epoch: map.current().epoch,
                time: env.clock.now(),
                counters: counters(),
            };
            let mut trouble = hear(env, self.check_in(check_in), map).await;
            if let Err(error) = self.local.hand_over_if_clock_is_wrong().await {
                trouble = Some(describe(&error));
            }
            last_trouble.note(trouble, map);
            next_round(env, map).await;
        }
    }

    /// Asks the leader, and every other node if that does not help. A node that lost its disk knows
    /// no leader until it is in the group. If the group has forgotten it since, it still takes an
    /// earlier leader for the present one.
    pub(super) async fn check_in(&self, check_in: CheckIn) -> Result<CheckInAnswer, StoreError> {
        let leader = match self.local.register(check_in.clone()).await {
            Err(RaftMetadataError::NotLeader { leader }) => leader,
            answer => return Ok(answer?),
        };
        let mut failure = StoreError::from(RaftMetadataError::NotLeader { leader });
        let mut asked = FuturesUnordered::new();
        if let Some(leader) = leader.filter(|leader| self.others.contains_key(leader)) {
            asked.push(self.check_in_with(leader, check_in.clone()));
            match self.local.env.timeout(PATIENCE, asked.next()).await {
                Ok(Some(Ok(answer))) => return Ok(answer),
                Ok(Some(Err(error))) => failure = error,
                Ok(None) | Err(_) => {}
            }
        }
        let others = self.others.keys().filter(|node| Some(**node) != leader);
        asked.extend(others.map(|node| self.check_in_with(*node, check_in.clone())));
        while let Some(answer) = asked.next().await {
            if answer.is_ok() {
                return answer;
            }
        }
        Err(failure)
    }

    async fn check_in_with(
        &self,
        node: NodeId,
        check_in: CheckIn,
    ) -> Result<CheckInAnswer, StoreError> {
        let Some(other) = self.others.get(&node) else {
            return Err(RaftMetadataError::NotLeader { leader: None }.into());
        };
        let answer = CheckIns::check_in(other, check_in).await?;
        let clock = &*self.local.env.clock;
        self.local.attendance.leader_answered(node, clock);
        Ok(answer)
    }
}

/// Waits for an answer and tells the map. Returns what is wrong, if anything is.
pub(super) async fn hear(
    env: &Env,
    asked: impl Future<Output = Result<CheckInAnswer, StoreError>>,
    map: &KnownMap,
) -> Option<String> {
    match env.timeout(ANSWER_TIME, asked).await {
        Ok(Ok(CheckInAnswer::Accepted(news))) => {
            map.hear(news);
            None
        }
        Ok(Ok(CheckInAnswer::NumberTaken(instance))) => {
            Some(format!("instance {instance} has this node's number"))
        }
        Ok(Err(error)) => Some(describe(&error)),
        Err(error) => Some(describe(&error)),
    }
}

/// Comes back after a second, or sooner if another node mentions a newer map.
pub(super) async fn next_round(env: &Env, map: &KnownMap) {
    tokio::select! {
        () = env.clock.sleep(EVERY) => {}
        () = async {
            env.clock.sleep(AT_LEAST).await;
            map.outdated().await;
        } => {}
    }
}

/// What was wrong in the last round. It is logged only when it changes.
#[derive(Default)]
pub(super) struct Trouble(Option<String>);

impl Trouble {
    pub(super) fn note(&mut self, trouble: Option<String>, map: &KnownMap) {
        if trouble == self.0 {
            return;
        }
        match &trouble {
            Some(trouble) => warn!(%trouble, "something is wrong between this node and the group"),
            None => info!(epoch = %map.current().epoch, "all is well with the group"),
        }
        self.0 = trouble;
    }
}

pub(super) fn describe(error: &dyn Error) -> String {
    match error.source() {
        Some(source) => format!("{error}: {}", describe(source)),
        None => error.to_string(),
    }
}
