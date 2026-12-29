use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{ClusterEvent, Logged, Reply, VideoId};

/// What the events say about videos and the cluster. One node counts for all of them. `None` means
/// that it has no answer right now.
pub trait Analytics: Send + Sync {
    /// The viewers of each of these videos, in the same order. There is no answer while the node is
    /// catching up or cannot reach the event log, because the numbers would be too low.
    fn viewers(&self, videos: Vec<VideoId>) -> Reply<'_, Option<Vec<u64>>>;

    fn stats(&self, video: VideoId) -> Reply<'_, Option<VideoStats>>;

    /// The latest events that the node knows, at most 1,000 of them, the oldest first.
    fn timeline(&self) -> Reply<'_, Option<Vec<Logged<ClusterEvent>>>>;
}

/// What the node knows about one video.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VideoStats {
    /// Left out when `Analytics::viewers` has no answer.
    pub viewers: Option<u64>,
    pub totals: Totals,
    /// How often each segment was played. Those that nobody has played are left out.
    pub plays: BTreeMap<u32, u64>,
}

/// The sums over everybody since a video was saved.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Totals {
    /// How often somebody began to watch.
    pub views: u64,
    pub stalls: u64,
    /// How long the video stood still in all of them.
    pub stalled_millis: u64,
    /// How often somebody began to save the file.
    pub downloads: u64,
}

impl Totals {
    pub fn add(&mut self, more: Self) {
        self.views = self.views.saturating_add(more.views);
        self.stalls = self.stalls.saturating_add(more.stalls);
        self.stalled_millis = self.stalled_millis.saturating_add(more.stalled_millis);
        self.downloads = self.downloads.saturating_add(more.downloads);
    }
}
