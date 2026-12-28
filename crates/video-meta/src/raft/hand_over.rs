use std::{collections::BTreeSet, time::Duration};

use openraft::{Instant, async_runtime::WatchReceiver};
use tracing::{info, warn};
use video_types::InstanceId;

use super::RaftMetadata;

/// The leader sends a heartbeat every 100 ms.
const LONGEST_SILENCE: Duration = Duration::from_millis(500);
const TIME_TO_TAKE_OVER: Duration = Duration::from_secs(1);

impl RaftMetadata {
    /// Asks another node to lead, if this one does. Call it before [`shutdown`](Self::shutdown), or
    /// the others notice only after their election timeout that nobody leads.
    ///
    /// openraft asks once and does not say whether it worked, so this waits for a moment. If no
    /// node takes over, the others elect a leader as they do after a crash.
    pub async fn hand_over(&self) {
        let Some(successor) = self.best_follower() else {
            return;
        };
        let handing_over = async {
            self.raft.trigger().transfer_leader(successor).await.ok()?;
            let mut metrics = self.raft.metrics();
            loop {
                let leader = metrics.borrow_watched().current_leader;
                if leader.is_some_and(|leader| leader != self.instance_id) {
                    return Some(leader);
                }
                metrics.changed().await.ok()?;
            }
        };
        match self.env.timeout(TIME_TO_TAKE_OVER, handing_over).await {
            Ok(Some(_)) => info!("another node leads now"),
            Ok(None) | Err(_) => warn!("no other node has taken over the lead"),
        }
    }

    /// Of the voters that still answer, the one with most of the log. `None` if this node does not
    /// lead. openraft would also let a node lead that only receives the log.
    fn best_follower(&self) -> Option<InstanceId> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let (heartbeats, replicated) = (metrics.heartbeat.as_ref()?, metrics.replication.as_ref()?);
        let voters: BTreeSet<_> = metrics.membership_config.voter_ids().collect();
        let answering = heartbeats.iter().filter(|(instance_id, answered)| {
            let answers = answered.is_some_and(|at| at.elapsed() < LONGEST_SILENCE);
            answers && **instance_id != self.instance_id && voters.contains(*instance_id)
        });
        let best = answering.max_by_key(|(instance_id, _)| replicated.get(instance_id));
        best.map(|(instance_id, _)| *instance_id)
    }
}
