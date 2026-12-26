//! Counts who watches what, from the events in the log. All time comes from the events, so reading
//! the same ones again gives the same counts.

mod counts;
mod node;
mod partition;
mod store;
mod timeline;
mod viewers;
mod window;

pub use counts::{CountChanges, Counts, Decision};
pub use node::{AnalyticsNode, NoAnswer};
pub use store::{FileError, Saved, Store};
pub use timeline::{Timeline, TimelineChanges};
pub use window::WINDOW;

/// When a video turns hot or cool. The gap between both keeps it from flipping back and forth.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Thresholds {
    /// This many viewers make a video hot.
    pub hot: u32,
    /// The number of viewers is the average of so many windows.
    pub averaged: u32,
    /// With fewer viewers than this, a video is quiet.
    pub quiet: u32,
    /// A video cools after so many quiet windows in a row.
    pub cool_after: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidThresholds {
    #[error("a video without viewers would be hot, or no window would count")]
    Zero,
    #[error("a video that has just turned hot would be quiet")]
    QuietAboveHot,
}

impl Thresholds {
    pub fn check(self) -> Result<Self, InvalidThresholds> {
        if self.hot == 0 || self.averaged == 0 || self.cool_after == 0 {
            return Err(InvalidThresholds::Zero);
        }
        if self.quiet > self.hot {
            return Err(InvalidThresholds::QuietAboveHot);
        }
        Ok(self)
    }
}

impl Default for Thresholds {
    fn default() -> Self {
        Self {
            hot: 50,
            averaged: 12,
            quiet: 15,
            cool_after: 90,
        }
    }
}
