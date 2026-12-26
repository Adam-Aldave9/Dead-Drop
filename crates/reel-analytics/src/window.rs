use std::time::Duration;

use reel_types::{TimeWindow, Timestamp};

pub const WINDOW: Duration = Duration::from_secs(10);

pub(crate) const fn window_of(time: Timestamp) -> TimeWindow {
    TimeWindow::new(time.as_millis() / 10_000)
}

pub(crate) const fn next(window: TimeWindow) -> TimeWindow {
    TimeWindow::new(window.get().saturating_add(1))
}

pub(crate) const fn previous(window: TimeWindow) -> TimeWindow {
    TimeWindow::new(window.get().saturating_sub(1))
}

/// How many windows there are from an earlier one up to this one.
pub(crate) const fn since(window: TimeWindow, earlier: TimeWindow) -> u64 {
    window.get().saturating_sub(earlier.get())
}
