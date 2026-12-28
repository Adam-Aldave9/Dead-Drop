use std::{error::Error, time::Duration};

use tracing::{debug, warn};
use video_types::{Command, MapChange, Node, NodeState, Outcome, RequestId};

use super::{RaftMetadata, RaftMetadataError};

const EVERY: Duration = Duration::from_secs(1);
/// If a round comes later than this, the node itself stood still, like a laptop that slept. It has
/// heard from nobody in the meantime, so the silence says nothing about the others.
pub(super) const LONGEST_PAUSE: Duration = Duration::from_secs(3);

impl RaftMetadata {
    /// While this node leads, marks others as Down on the cluster map once they have been silent
    /// for too long. They return to the map with their next check-in. It can be dropped at any time.
    pub async fn watch_nodes(&self) -> ! {
        let clock = &*self.env.clock;
        loop {
            let before = clock.instant();
            clock.sleep(EVERY).await;
            if clock.instant().saturating_duration_since(before) > LONGEST_PAUSE {
                self.attendance.excuse_all(clock);
            }
            if let Err(error) = self.mark_lost_nodes().await {
                let error = &error as &dyn Error;
                debug!(error, "cannot mark a lost node as Down yet");
            }
        }
    }

    async fn mark_lost_nodes(&self) -> Result<(), RaftMetadataError> {
        let Ok(term) = self.leading_term() else {
            return Ok(());
        };
        loop {
            let map = self.state.read(|state| state.cluster_map().clone());
            let clock = &*self.env.clock;
            let Some((node_id, node)) = self.attendance.lost(term, self.node_id, &map, clock)
            else {
                return Ok(());
            };
            let node = Node {
                state: NodeState::Down,
                ..node.clone()
            };
            let update = |_| Command::UpdateClusterMap {
                epoch: map.epoch,
                change: MapChange::SetNode { node_id, node },
            };
            let request_id = RequestId::from_bytes(self.env.random_bytes());
            let Outcome::ClusterMapUpdated(epoch) = self.write(request_id, update).await? else {
                // The map has just changed, so the next round looks at it again.
                return Ok(());
            };
            warn!(%node_id, %epoch, "a node has been silent for too long and is marked Down");
        }
    }
}
