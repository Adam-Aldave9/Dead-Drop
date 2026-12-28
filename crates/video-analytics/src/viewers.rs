use std::{
    collections::{BTreeSet, VecDeque},
    mem,
};

use serde::{Deserialize, Serialize};
use video_types::{SessionId, TimeWindow};

use crate::Thresholds;

/// The viewers of one video.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Viewers {
    /// In the window that is still open.
    sessions: BTreeSet<SessionId>,
    /// How many sessions each of the last windows had. The latest is at the end.
    closed: VecDeque<u32>,
    last_busy: Option<TimeWindow>,
}

impl Viewers {
    pub fn watch(&mut self, session: SessionId) {
        self.sessions.insert(session);
    }

    pub fn close(&mut self, window: TimeWindow, thresholds: &Thresholds) {
        let sessions = mem::take(&mut self.sessions).len();
        self.closed
            .push_back(u32::try_from(sessions).unwrap_or(u32::MAX));
        while self.closed.len() > averaged(thresholds) {
            self.closed.pop_front();
        }
        if self.average(thresholds) >= u64::from(thresholds.quiet) {
            self.last_busy = Some(window);
        }
    }

    /// Rounded down. Windows from before the first event had no viewers.
    pub fn average(&self, thresholds: &Thresholds) -> u64 {
        self.sum() / u64::from(thresholds.averaged.max(1))
    }

    /// Rounded up, so that a single viewer who has missed a window is still there.
    pub fn shown(&self, thresholds: &Thresholds) -> u64 {
        let averaged = u64::from(thresholds.averaged.max(1));
        self.sum().div_ceil(averaged)
    }

    fn sum(&self) -> u64 {
        self.closed.iter().copied().map(u64::from).sum()
    }

    pub fn last_busy(&self) -> Option<TimeWindow> {
        self.last_busy
    }

    pub fn nobody_watches(&self) -> bool {
        self.sessions.is_empty() && self.closed.iter().all(|&count| count == 0)
    }
}

fn averaged(thresholds: &Thresholds) -> usize {
    usize::try_from(thresholds.averaged.max(1)).unwrap_or(usize::MAX)
}
