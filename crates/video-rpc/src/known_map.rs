use std::{
    collections::BTreeSet,
    mem,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use tokio::sync::{Notify, watch};
use video_env::{Env, TimedOut};
use video_types::{ClusterMap, Epoch, HotList, LogPosition, News, NodeId};

/// Long enough for the group to elect a new leader.
const FETCH_TIME: Duration = Duration::from_secs(3);

/// The newest cluster map and hot list that this node has heard of, and who does not respond at the
/// moment. All parts of a node share one.
pub struct KnownMap {
    env: Env,
    newest: watch::Sender<Newest>,
    /// The newest epoch that another node has mentioned.
    mentioned: Mutex<Epoch>,
    suspects: Mutex<Arc<BTreeSet<NodeId>>>,
    outdated: Notify,
}

#[derive(Default)]
struct Newest {
    map: Arc<ClusterMap>,
    is_confirmed: bool,
    hot: Arc<HotList>,
}

impl Newest {
    /// Returns whether the map is newer.
    fn learn(&mut self, map: ClusterMap) -> bool {
        let is_newer = map.epoch > self.map.epoch;
        if is_newer {
            self.map = Arc::new(map);
        }
        is_newer
    }
}

impl KnownMap {
    pub fn new(env: Env) -> Self {
        Self {
            env,
            newest: watch::Sender::default(),
            mentioned: Mutex::default(),
            suspects: Mutex::default(),
            outdated: Notify::new(),
        }
    }

    pub fn current(&self) -> Arc<ClusterMap> {
        Arc::clone(&self.newest.borrow().map)
    }

    /// The same map, or `None` if this node has not heard from the leader since it started. It may
    /// then have acted on a newer map before.
    pub fn confirmed(&self) -> Option<Arc<ClusterMap>> {
        let newest = self.newest.borrow();
        newest.is_confirmed.then(|| Arc::clone(&newest.map))
    }

    /// The nodes that the leader named when this one last heard from it.
    pub fn suspects(&self) -> Arc<BTreeSet<NodeId>> {
        let suspects = self.suspects.lock();
        Arc::clone(&suspects.unwrap_or_else(PoisonError::into_inner))
    }

    /// The videos that the leader named when they last changed.
    pub fn hot_list(&self) -> Arc<HotList> {
        Arc::clone(&self.newest.borrow().hot)
    }

    pub fn hear(&self, news: News) {
        self.newest.send_if_modified(|newest| {
            let is_newer = news.newer_map.is_some_and(|map| newest.learn(map));
            let was_confirmed = mem::replace(&mut newest.is_confirmed, true);
            let is_hot_list_newer = news.hot.version > newest.hot.version;
            if is_hot_list_newer {
                newest.hot = Arc::new(news.hot);
            }
            is_newer || !was_confirmed || is_hot_list_newer
        });
        let mut suspects = self.suspects.lock().unwrap_or_else(PoisonError::into_inner);
        *suspects = Arc::new(news.suspects);
    }

    /// Keeps the map if it is newer. Only [`hear`](Self::hear) confirms it.
    pub fn learn(&self, map: ClusterMap) {
        self.newest.send_if_modified(|newest| newest.learn(map));
    }

    /// Completes once this node has a newer map than that.
    pub async fn newer_than(&self, epoch: Epoch) {
        let mut newest = self.newest.subscribe();
        // This only fails if the sender is gone, and `self` has it.
        let _ = newest.wait_for(|newest| newest.map.epoch > epoch).await;
    }

    /// Completes once this node has a newer hot list than that.
    pub async fn newer_hot_list(&self, version: LogPosition) {
        let mut newest = self.newest.subscribe();
        // This only fails if the sender is gone, and `self` has it.
        let _ = newest.wait_for(|newest| newest.hot.version > version).await;
    }

    /// Completes once this node needs to hear from the leader. Whoever waits here should ask it.
    pub async fn outdated(&self) {
        self.outdated.notified().await;
    }

    pub(crate) fn env(&self) -> &Env {
        &self.env
    }

    pub(crate) fn heard_of(&self, epoch: Epoch) {
        if epoch > self.current().epoch {
            let mentioned = self.mentioned.lock();
            let mut mentioned = mentioned.unwrap_or_else(PoisonError::into_inner);
            *mentioned = epoch.max(*mentioned);
            self.outdated.notify_one();
        }
    }

    /// Waits a moment for the newest map that another node has mentioned.
    pub(crate) async fn catch_up(&self) -> Result<(), TimedOut> {
        let mentioned = *self
            .mentioned
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.when(|newest| newest.map.epoch >= mentioned).await
    }

    /// Waits until this node has a map with at least this epoch. After a start, it also waits until
    /// the leader has confirmed the map, so that the epoch of a node never goes back.
    pub(crate) async fn reach(&self, epoch: Epoch) -> Result<Arc<ClusterMap>, TimedOut> {
        self.heard_of(epoch);
        self.when(|newest| newest.is_confirmed && newest.map.epoch >= epoch)
            .await?;
        Ok(self.current())
    }

    async fn when(&self, is_ready: impl Fn(&Newest) -> bool) -> Result<(), TimedOut> {
        let mut newest = self.newest.subscribe();
        if !is_ready(&newest.borrow()) {
            self.outdated.notify_one();
        }
        // This only fails if the sender is gone, and `self` has it.
        let ready = async { drop(newest.wait_for(is_ready).await) };
        self.env.timeout(FETCH_TIME, ready).await
    }
}

#[cfg(test)]
mod tests {
    use video_types::VideoId;

    use super::*;

    fn map(epoch: u64) -> ClusterMap {
        ClusterMap {
            epoch: Epoch::new(epoch),
            ..ClusterMap::default()
        }
    }

    fn news(newer_map: Option<ClusterMap>) -> News {
        News {
            newer_map,
            ..News::default()
        }
    }

    #[test]
    fn only_the_leader_confirms_a_map_and_it_never_gets_older() {
        let known = KnownMap::new(Env::real());
        known.learn(map(3));
        assert_eq!(
            (known.current().epoch, known.confirmed()),
            (Epoch::new(3), None)
        );
        known.hear(news(None));
        assert_eq!(*known.confirmed().unwrap(), map(3));
        known.hear(news(Some(map(2))));
        known.learn(map(1));
        assert_eq!(*known.confirmed().unwrap(), map(3));
        known.learn(map(4));
        assert_eq!(*known.confirmed().unwrap(), map(4));
    }

    #[test]
    fn the_hot_list_never_gets_older() {
        let known = KnownMap::new(Env::real());
        let hot = |version, videos: &[u8]| HotList {
            version: LogPosition::new(version),
            videos: videos
                .iter()
                .map(|byte| VideoId::from_bytes([*byte; 16]))
                .collect(),
        };
        let hear = |hot: &HotList| {
            known.hear(News {
                hot: hot.clone(),
                ..News::default()
            });
        };
        assert_eq!(*known.hot_list(), HotList::default());
        for (heard, newest) in [
            (hot(5, &[1, 2]), hot(5, &[1, 2])),
            (hot(4, &[3]), hot(5, &[1, 2])),
            (HotList::default(), hot(5, &[1, 2])),
            (hot(6, &[]), hot(6, &[])),
        ] {
            hear(&heard);
            assert_eq!(*known.hot_list(), newest);
        }
    }
}
