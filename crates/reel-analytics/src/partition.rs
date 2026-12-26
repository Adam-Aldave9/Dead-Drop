use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
    time::Duration,
};

use reel_types::{Offset, Record, SessionId, TimeWindow, Timestamp, VideoId};
use serde::{Deserialize, Serialize};

use crate::{
    Thresholds,
    viewers::Viewers,
    window::{self, window_of},
};

/// The node writes a tick into every window. If so many are missing, the log was away.
const MOST_SILENT_WINDOWS: u64 = 3;
/// A clock that goes back further was wrong before.
const MOST_BACK: Duration = Duration::from_secs(60);

/// What is known from one partition. A video's events are all in the same one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Viewing {
    place: Place,
    videos: BTreeMap<VideoId, Viewers>,
    /// Since the last save.
    changed: BTreeSet<VideoId>,
}

/// How far the partition has been read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Place {
    next: Offset,
    clock: Option<Clock>,
    /// The log has gone back, so events up to this time may have been counted already.
    repeats_until: Option<Timestamp>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Clock {
    /// The time of the latest event.
    now: Timestamp,
    /// The first window since the log was last away.
    since: TimeWindow,
}

impl Viewing {
    pub fn restore(place: Place, videos: BTreeMap<VideoId, Viewers>) -> Self {
        Self {
            place,
            videos,
            changed: BTreeSet::new(),
        }
    }

    pub fn place(&self) -> Place {
        self.place
    }

    /// The videos that have changed since the last call. One without viewers is gone.
    pub fn take_changes(&mut self) -> impl Iterator<Item = (VideoId, Option<Viewers>)> {
        let changed = mem::take(&mut self.changed).into_iter();
        changed.map(|video| (video, self.videos.get(&video).cloned()))
    }

    pub fn next(&self) -> Offset {
        self.place.next
    }

    /// The log no longer has the offset that comes next, and has started with its oldest event. If
    /// it has lost only its latest events, the others come again. If it has lost all, they are new.
    /// Their time tells which.
    pub fn go_back(&mut self) {
        let counted = self.place.clock.map(|clock| clock.now);
        self.place.repeats_until = self.place.repeats_until.max(counted);
    }

    /// Whatever comes now has not been counted yet.
    pub fn end_repeats(&mut self) {
        self.place.repeats_until = None;
    }

    /// Moves on to this event, and tells whether to count it.
    pub fn advance(&mut self, record: &Record, thresholds: &Thresholds) -> bool {
        self.place.next = record.offset.next();
        let counted = self.place.repeats_until;
        if counted.is_some_and(|counted| record.time <= counted) {
            return false;
        }
        self.place.repeats_until = None;
        self.pass_time(record.time, thresholds);
        true
    }

    fn pass_time(&mut self, time: Timestamp, thresholds: &Thresholds) {
        let window = window_of(time);
        let start = Clock {
            now: time,
            since: window,
        };
        let clock = self.place.clock.get_or_insert(start);
        let open = window_of(clock.now);
        let went_back = time < clock.now && time.abs_diff(clock.now) > MOST_BACK;
        if went_back || window::since(window, open) > MOST_SILENT_WINDOWS + 1 {
            *clock = start;
            self.changed.extend(self.videos.keys());
            self.videos.clear();
            return;
        }
        clock.now = clock.now.max(time);
        if window <= open {
            return;
        }
        self.changed.extend(self.videos.keys());
        let mut closing = open;
        while closing < window {
            for viewers in self.videos.values_mut() {
                viewers.close(closing, thresholds);
            }
            closing = window::next(closing);
        }
        let cool_after = u64::from(thresholds.cool_after);
        self.videos.retain(|_, viewers| {
            let was_busy = viewers.last_busy();
            !viewers.nobody_watches()
                || was_busy
                    .is_some_and(|busy| window::since(window, window::next(busy)) < cool_after)
        });
    }

    pub fn watch(&mut self, video: VideoId, session: SessionId) {
        self.videos.entry(video).or_default().watch(session);
        self.changed.insert(video);
    }

    pub fn viewers<'a>(
        &'a self,
        thresholds: &'a Thresholds,
    ) -> impl Iterator<Item = (VideoId, u64)> + 'a {
        let average =
            |(video, viewers): (&VideoId, &Viewers)| (*video, viewers.average(thresholds));
        self.videos.iter().map(average)
    }

    pub fn shown_viewers(&self, video: VideoId, thresholds: &Thresholds) -> u64 {
        let viewers = self.videos.get(&video);
        viewers.map_or(0, |viewers| viewers.shown(thresholds))
    }

    /// How many windows in a row the video has been quiet, up to the last one that has closed.
    pub fn quiet_windows(&self, video: VideoId) -> u64 {
        self.place.clock.map_or(0, |clock| {
            let last_busy = self.videos.get(&video).and_then(Viewers::last_busy);
            let quiet_from = last_busy.map_or(clock.since, window::next);
            window::since(window_of(clock.now), quiet_from)
        })
    }

    pub fn last_closed(&self) -> Option<TimeWindow> {
        let clock = self.place.clock?;
        let open = window_of(clock.now);
        (open > clock.since).then(|| window::previous(open))
    }
}
