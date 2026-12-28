use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use video_types::{Heat, HotList, LogPosition, Outcome, TimeWindow, VideoId};

/// The last decision about each video. One without any is cool.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct HotVideos {
    /// Where the set of hot videos last changed.
    version: LogPosition,
    decisions: BTreeMap<VideoId, HeatDecision>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct HeatDecision {
    heat: Heat,
    window: TimeWindow,
}

impl HotVideos {
    pub(super) fn version(&self) -> LogPosition {
        self.version
    }

    pub(super) fn list(&self) -> HotList {
        HotList {
            version: self.version,
            videos: self.hot().collect(),
        }
    }

    pub(super) fn hot(&self) -> impl Iterator<Item = VideoId> {
        let decisions = self.decisions.iter();
        let hot = decisions.filter(|(_, last)| last.heat == Heat::Hot);
        hot.map(|(id, _)| *id)
    }

    /// The video must exist.
    pub(super) fn set(
        &mut self,
        position: LogPosition,
        video: VideoId,
        heat: Heat,
        window: TimeWindow,
    ) -> Outcome {
        let last = self.decisions.get(&video);
        if last.is_some_and(|last| (last.window, last.heat) == (window, heat)) {
            return Outcome::HeatSet;
        }
        if last.is_some_and(|last| last.window >= window) {
            return Outcome::OutdatedWindow;
        }
        let was = last.map_or(Heat::Cool, |last| last.heat);
        match (was, heat) {
            (Heat::Hot, Heat::Hot) | (Heat::Cool, Heat::Cool) => {}
            (Heat::Hot, Heat::Cool) => self.version = position,
            (Heat::Cool, Heat::Hot) => {
                if self.hot().count() >= HotList::MOST_VIDEOS {
                    return Outcome::HotListFull;
                }
                self.version = position;
            }
        }
        self.decisions.insert(video, HeatDecision { heat, window });
        Outcome::HeatSet
    }

    /// Returns whether the video was hot.
    pub(super) fn forget(&mut self, position: LogPosition, video: VideoId) -> bool {
        let last = self.decisions.remove(&video);
        let was_hot = last.is_some_and(|last| last.heat == Heat::Hot);
        if was_hot {
            self.version = position;
        }
        was_hot
    }
}
