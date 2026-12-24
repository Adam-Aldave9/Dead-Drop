use std::{error::Error, time::Duration};

use futures_util::{StreamExt, stream::FuturesUnordered};
use openraft::ReadPolicy;
use reel_rpc::{CheckIns, KnownMap};
use reel_types::{
    CheckIn, CheckInAnswer, Cluster, Command, Counters, FailureDomain, MapChange, Node, Outcome,
    Reply, RequestId, StoreError, api::ClusterStatus,
};
use tracing::{debug, info, warn};

use super::{GroupMetadata, RaftMetadata, RaftMetadataError, attendance};

const EVERY: Duration = Duration::from_secs(1);
/// Between two check-ins of a node that keeps hearing of a newer map but cannot get it.
const AT_LEAST: Duration = Duration::from_millis(100);
/// Short, so that a node soon turns to the next leader when one vanishes.
const ANSWER_TIME: Duration = Duration::from_secs(2);
/// The cluster panel asks once a second.
const STATUS_TIME: Duration = Duration::from_secs(1);
/// How often the leader tries to change the map while other changes come first.
const ATTEMPTS: usize = 5;

/// What a node says about itself when it checks in.
pub struct Profile {
    /// Where the other nodes reach it, as a host and a port.
    pub address: String,
    /// The most bytes of chunks that it keeps.
    pub capacity: u64,
    pub failure_domain: FailureDomain,
}

impl RaftMetadata {
    /// Puts a new node on the map, and a known one whose address or capacity has changed.
    async fn register(&self, check_in: CheckIn) -> Result<CheckInAnswer, RaftMetadataError> {
        let term = self.leading_term()?;
        let (node_id, epoch) = (check_in.node_id, check_in.epoch);
        for attempt in 0..=ATTEMPTS {
            let map = self.state.read(|state| state.cluster_map().clone());
            let known = map.nodes.get(&node_id);
            if let Some(known) = known
                && known.instance_id != check_in.node.instance_id
            {
                return Ok(CheckInAnswer::NumberTaken(known.instance_id));
            }
            if attempt == 0 {
                // This comes before any entry, because it may be what confirms this node's clock.
                self.note(term, &check_in);
            }
            if known == Some(&check_in.node) {
                let is_newer = map.epoch > epoch;
                return Ok(if is_newer {
                    CheckInAnswer::NewerMap(map)
                } else {
                    CheckInAnswer::UpToDate
                });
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
        let map = self.state.read(|state| state.cluster_map().clone());
        let clock = &*self.env.clock;
        Ok(self.attendance.status(term, self.node_id, &map, clock))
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
        };
        let env = &self.local.env;
        let mut last_trouble = None;
        loop {
            map.learn(self.local.state.read(|state| state.cluster_map().clone()));
            let check_in = CheckIn {
                node_id: self.local.node_id,
                node: node.clone(),
                epoch: map.current().epoch,
                time: env.clock.now(),
                counters: counters(),
            };
            let mut trouble = None;
            match env.timeout(ANSWER_TIME, self.check_in(check_in)).await {
                Ok(Ok(CheckInAnswer::UpToDate)) => {}
                Ok(Ok(CheckInAnswer::NewerMap(newer))) => map.learn(newer),
                Ok(Ok(CheckInAnswer::NumberTaken(instance))) => {
                    trouble = Some(format!("instance {instance} has this node's number"));
                }
                Ok(Err(error)) => trouble = Some(describe(&error)),
                Err(error) => trouble = Some(describe(&error)),
            }
            if let Err(error) = self.local.hand_over_if_clock_is_wrong().await {
                trouble = Some(describe(&error));
            }
            if trouble != last_trouble {
                match &trouble {
                    Some(trouble) => {
                        warn!(%trouble, "something is wrong between this node and the group")
                    }
                    None => info!(epoch = %map.current().epoch, "all is well with the group"),
                }
                last_trouble = trouble;
            }
            tokio::select! {
                () = env.clock.sleep(EVERY) => {}
                () = async {
                    env.clock.sleep(AT_LEAST).await;
                    map.outdated().await;
                } => {}
            }
        }
    }

    /// Asks every other node if this one knows no leader. A node that lost its disk never does,
    /// because the group does not talk to it.
    pub(super) async fn check_in(&self, check_in: CheckIn) -> Result<CheckInAnswer, StoreError> {
        let clock = &*self.local.env.clock;
        let answer = self.local.register(check_in.clone()).await;
        if let Err(RaftMetadataError::NotLeader { leader: None }) = answer {
            let others = self.others.iter();
            let asked = others.map(|(node_id, other)| {
                let check_in = check_in.clone();
                async { (*node_id, CheckIns::check_in(other, check_in).await) }
            });
            let mut answers = asked.collect::<FuturesUnordered<_>>();
            while let Some((node_id, answer)) = answers.next().await {
                if answer.is_ok() {
                    self.local.attendance.leader_answered(node_id, clock);
                    return answer;
                }
            }
        }
        let leader = match &answer {
            Err(RaftMetadataError::NotLeader { leader }) => *leader,
            _ => None,
        };
        let answer = self
            .or_ask_leader(answer, |leader| CheckIns::check_in(leader, check_in))
            .await;
        if let (Some(leader), Ok(_)) = (leader, &answer) {
            self.local.attendance.leader_answered(leader, clock);
        }
        answer
    }
}

fn describe(error: &dyn Error) -> String {
    match error.source() {
        Some(source) => format!("{error}: {}", describe(source)),
        None => error.to_string(),
    }
}
