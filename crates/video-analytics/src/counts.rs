use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    mem,
};

use video_types::{
    AnalyticsId, Event, Heat, Offset, Partition, PlaybackEvent, Record, TimeWindow, Timestamp,
    Totals, VideoId,
};

use crate::{
    Thresholds,
    partition::{Place, Viewing},
    viewers::Viewers,
    window,
};

/// Nobody can use a decision that is older than this. A newer one than the node's own clock allows
/// would make the metadata ignore all decisions until then.
const MOST_WINDOWS_OFF: u64 = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decision {
    pub video: VideoId,
    pub heat: Heat,
    /// The last window that it is based on.
    pub window: TimeWindow,
}

/// What the playback events say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Counts {
    thresholds: Thresholds,
    partitions: BTreeMap<Partition, Viewing>,
    /// The partitions with new events since the last save.
    read: BTreeSet<Partition>,
    /// Since the last save.
    plays: BTreeMap<(VideoId, u32), u64>,
    /// Since the last save.
    totals: BTreeMap<VideoId, Totals>,
    unreadable: u64,
    /// What the ticks carry that were written since the start, or since the log last went back.
    me: Option<AnalyticsId>,
    /// The partitions in which such a tick has come back.
    caught_up: BTreeSet<Partition>,
}

/// What has changed since the last save.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CountChanges {
    pub(crate) places: Vec<(Partition, Place)>,
    /// Without viewers, a video is gone.
    pub(crate) viewers: Vec<(Partition, VideoId, Option<Viewers>)>,
    /// How often each segment was played, on top of what is saved.
    pub plays: BTreeMap<(VideoId, u32), u64>,
    /// On top of what is saved.
    pub totals: BTreeMap<VideoId, Totals>,
}

impl CountChanges {
    pub fn is_empty(&self) -> bool {
        self.places.is_empty()
    }
}

impl Counts {
    pub fn new(thresholds: Thresholds, partitions: impl IntoIterator<Item = Partition>) -> Self {
        let empty = |partition| (partition, Viewing::default());
        Self::restore(thresholds, partitions.into_iter().map(empty).collect())
    }

    pub(crate) fn restore(
        thresholds: Thresholds,
        partitions: BTreeMap<Partition, Viewing>,
    ) -> Self {
        Self {
            thresholds,
            partitions,
            read: BTreeSet::new(),
            plays: BTreeMap::new(),
            totals: BTreeMap::new(),
            unreadable: 0,
            me: None,
            caught_up: BTreeSet::new(),
        }
    }

    /// Goes into the next ticks. Ask for it each time, because it can change.
    pub fn id(&mut self, new: impl FnOnce() -> AnalyticsId) -> AnalyticsId {
        *self.me.get_or_insert_with(new)
    }

    pub fn partitions(&self) -> impl Iterator<Item = Partition> {
        self.partitions.keys().copied()
    }

    /// Where to read on.
    pub fn next(&self, partition: Partition) -> Offset {
        let viewing = self.partitions.get(&partition);
        viewing.map(Viewing::next).unwrap_or_default()
    }

    /// Hands over what has to be saved, together and before anything that comes later.
    pub fn take_changes(&mut self) -> CountChanges {
        let mut changes = CountChanges {
            plays: mem::take(&mut self.plays),
            totals: mem::take(&mut self.totals),
            ..CountChanges::default()
        };
        for partition in mem::take(&mut self.read) {
            if let Some(viewing) = self.partitions.get_mut(&partition) {
                changes.places.push((partition, viewing.place()));
                let viewers = viewing.take_changes();
                let viewers = viewers.map(|(video, viewers)| (partition, video, viewers));
                changes.viewers.extend(viewers);
            }
        }
        changes
    }

    pub fn apply(&mut self, partition: Partition, record: &Record) {
        self.read.insert(partition);
        let viewing = self.partitions.entry(partition).or_default();
        if record.offset < viewing.next() {
            viewing.go_back();
            self.me = None;
            self.caught_up.clear();
        }
        let event = PlaybackEvent::from_bytes(&record.event);
        if let Ok(PlaybackEvent::Tick { analytics, .. }) = event
            && self.me == Some(analytics)
        {
            viewing.end_repeats();
            self.caught_up.insert(partition);
        }
        if !viewing.advance(record, &self.thresholds) {
            return;
        }
        match event {
            Ok(PlaybackEvent::SegmentSent { video, session, .. }) => viewing.watch(video, session),
            Ok(PlaybackEvent::SegmentPlayed {
                video,
                session,
                segment,
            }) => {
                // It may come from the player's memory, and then no gateway has sent it.
                viewing.watch(video, session);
                let plays = self.plays.entry((video, segment)).or_default();
                *plays = plays.saturating_add(1);
            }
            Ok(PlaybackEvent::Started { video, .. }) => self.total(video).add(Totals {
                views: 1,
                ..Totals::default()
            }),
            Ok(PlaybackEvent::Stall { video, millis, .. }) => self.total(video).add(Totals {
                stalls: 1,
                stalled_millis: millis.into(),
                ..Totals::default()
            }),
            Ok(PlaybackEvent::Downloaded { video }) => self.total(video).add(Totals {
                downloads: 1,
                ..Totals::default()
            }),
            Ok(PlaybackEvent::Seek { .. } | PlaybackEvent::Tick { .. }) => {}
            Err(_) => self.unreadable = self.unreadable.saturating_add(1),
        }
    }

    fn total(&mut self, video: VideoId) -> &mut Totals {
        self.totals.entry(video).or_default()
    }

    /// Everything that somebody watches now or did so a short time ago.
    pub fn viewers(&self) -> BTreeMap<VideoId, u64> {
        let mut all = BTreeMap::new();
        for viewing in self.partitions.values() {
            for (video, viewers) in viewing.viewers(&self.thresholds) {
                let sum: &mut u64 = all.entry(video).or_default();
                *sum = sum.saturating_add(viewers);
            }
        }
        all
    }

    /// What to show for a video. There is no answer while the node is still catching up or the log
    /// is away, because the number would be too low.
    pub fn shown_viewers(&self, video: VideoId, now: Timestamp) -> Option<u64> {
        self.decided_window(now)?;
        let partitions = self.partitions.values();
        let viewers = partitions.map(|viewing| viewing.shown_viewers(video, &self.thresholds));
        Some(viewers.fold(0, u64::saturating_add))
    }

    /// Events that were skipped because this version does not know them.
    pub fn unreadable(&self) -> u64 {
        self.unreadable
    }

    /// What should change on the hot list, with the most popular videos first. There is nothing
    /// before the node has read all that happened while it was away. `now` is its own clock.
    pub fn decisions(&self, hot: &BTreeSet<VideoId>, now: Timestamp) -> Vec<Decision> {
        let Some(window) = self.decided_window(now) else {
            return Vec::new();
        };
        let mut popular: Vec<_> = self.viewers().into_iter().collect();
        popular.retain(|(video, viewers)| {
            *viewers >= u64::from(self.thresholds.hot) && !hot.contains(video)
        });
        popular.sort_by_key(|&(_, viewers)| Reverse(viewers));
        let popular = popular.into_iter().map(|(video, _)| (video, Heat::Hot));
        let quiet = hot.iter().filter(|video| self.is_quiet(**video));
        popular
            .chain(quiet.map(|video| (*video, Heat::Cool)))
            .map(|(video, heat)| Decision {
                video,
                heat,
                window,
            })
            .collect()
    }

    /// The last window that decisions could be based on right now.
    pub(crate) fn decided_window(&self, now: Timestamp) -> Option<TimeWindow> {
        let has_caught_up = |partition| self.caught_up.contains(partition);
        if !self.partitions.keys().all(has_caught_up) {
            return None;
        }
        let closed = self.partitions.values().map(Viewing::last_closed);
        let closed: Vec<_> = closed.collect::<Option<_>>()?;
        let now = TimeWindow::of(now);
        let is_current = |&closed: &TimeWindow| {
            window::since(closed, now).max(window::since(now, closed)) <= MOST_WINDOWS_OFF
        };
        closed.iter().all(is_current).then_some(())?;
        closed.into_iter().min()
    }

    /// Nobody knows which partition has the events of a video that has none, so all have to agree.
    fn is_quiet(&self, video: VideoId) -> bool {
        let cool_after = u64::from(self.thresholds.cool_after);
        let mut partitions = self.partitions.values();
        partitions.all(|viewing| viewing.quiet_windows(video) >= cool_after)
    }
}
