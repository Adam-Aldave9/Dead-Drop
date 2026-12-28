use std::collections::BTreeMap;

use video_types::{ChunkId, LiveList, Missing, VideoId};

/// The copies that should be on this node and are not.
#[derive(Clone, Default)]
pub(crate) struct Lacking {
    pub(crate) missing: Missing,
    /// How many fourth and fifth copies of each hot video.
    pub(crate) extra: BTreeMap<VideoId, u64>,
}

/// Why a chunk belongs on this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Need {
    /// The node is one of the first three homes.
    Always,
    WhileHot,
}

impl Lacking {
    pub(crate) fn new(list: &LiveList, chunks: &BTreeMap<ChunkId, Need>) -> Self {
        let mut lacking = Self {
            extra: list.hot_videos().map(|video| (video, 0)).collect(),
            ..Self::default()
        };
        for (id, need) in chunks {
            lacking.count(list, *id, *need, |count| count.saturating_add(1));
        }
        lacking
    }

    pub(crate) fn fetched(&mut self, list: &LiveList, id: ChunkId, need: Need) {
        self.count(list, id, need, |count| count.saturating_sub(1));
    }

    fn count(&mut self, list: &LiveList, id: ChunkId, need: Need, next: impl Fn(u64) -> u64) {
        match need {
            Need::Always => self.missing.copies = next(self.missing.copies),
            Need::WhileHot => {
                for video in list.hot_videos_with(id) {
                    let count = self.extra.entry(video).or_default();
                    *count = next(*count);
                }
            }
        }
    }
}
