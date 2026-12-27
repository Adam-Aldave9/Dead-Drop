use std::collections::BTreeMap;

use crate::{ClusterEvent, Logged, Reply, VideoId};

/// What the events say about videos and the cluster. One node counts for all of them. `None` means
/// that it has no answer right now.
pub trait Analytics: Send + Sync {
    /// The viewers of each of these videos, in the same order. There is no answer while the node is
    /// catching up or cannot reach the event log, because the numbers would be too low.
    fn viewers(&self, videos: Vec<VideoId>) -> Reply<'_, Option<Vec<u64>>>;

    /// How often each segment was played, as far as the node knows. Those that nobody has played are
    /// left out.
    fn plays(&self, video: VideoId) -> Reply<'_, Option<BTreeMap<u32, u64>>>;

    /// The latest events that the node knows, at most 1,000 of them, the oldest first.
    fn timeline(&self) -> Reply<'_, Option<Vec<Logged<ClusterEvent>>>>;
}
