use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use reel_env::{Env, TimedOut};
use reel_types::{ClusterMap, Epoch, News, NodeId};
use tokio::sync::{Notify, watch};

/// Long enough for the group to elect a new leader.
const FETCH_TIME: Duration = Duration::from_secs(3);

/// The newest cluster map that this node has heard of, and who does not respond at the moment. All
/// parts of a node share one.
pub struct KnownMap {
    env: Env,
    newest: watch::Sender<Arc<ClusterMap>>,
    suspects: Mutex<Arc<BTreeSet<NodeId>>>,
    outdated: Notify,
}

impl KnownMap {
    pub fn new(env: Env) -> Self {
        Self {
            env,
            newest: watch::Sender::default(),
            suspects: Mutex::default(),
            outdated: Notify::new(),
        }
    }

    pub fn current(&self) -> Arc<ClusterMap> {
        Arc::clone(&self.newest.borrow())
    }

    /// The nodes that the leader named when this one last heard from it.
    pub fn suspects(&self) -> Arc<BTreeSet<NodeId>> {
        let suspects = self.suspects.lock();
        Arc::clone(&suspects.unwrap_or_else(PoisonError::into_inner))
    }

    pub fn hear(&self, news: News) {
        if let Some(newer) = news.newer_map {
            self.learn(newer);
        }
        let mut suspects = self.suspects.lock().unwrap_or_else(PoisonError::into_inner);
        *suspects = Arc::new(news.suspects);
    }

    /// Keeps the map if it is newer.
    pub fn learn(&self, map: ClusterMap) {
        self.newest.send_if_modified(|newest| {
            let is_newer = map.epoch > newest.epoch;
            if is_newer {
                *newest = Arc::new(map);
            }
            is_newer
        });
    }

    /// Completes once this node has a newer map than that.
    pub async fn newer_than(&self, epoch: Epoch) {
        let mut newest = self.newest.subscribe();
        // This only fails if the sender is gone, and `self` has it.
        let _ = newest.wait_for(|newest| newest.epoch > epoch).await;
    }

    /// Completes once another node has mentioned a newer map. Whoever waits here should fetch it.
    pub async fn outdated(&self) {
        self.outdated.notified().await;
    }

    pub(crate) fn env(&self) -> &Env {
        &self.env
    }

    pub(crate) fn heard_of(&self, epoch: Epoch) {
        if epoch > self.current().epoch {
            self.outdated.notify_one();
        }
    }

    /// Waits until this node has a map with at least this epoch.
    pub(crate) async fn reach(&self, epoch: Epoch) -> Result<Arc<ClusterMap>, TimedOut> {
        let mut newest = self.newest.subscribe();
        self.heard_of(epoch);
        // This only fails if the sender is gone, and `self` has it.
        let reached = newest.wait_for(|newest| newest.epoch >= epoch);
        let _ = self.env.timeout(FETCH_TIME, reached).await?;
        Ok(self.current())
    }
}
