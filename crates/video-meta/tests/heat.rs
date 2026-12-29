//! Which videos are hot, whatever order the decisions about them arrive in.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::collections::{BTreeMap, BTreeSet};

use proptest::{prelude::*, sample::subsequence};
use video_meta::State;
use video_types::{
    ChunkId, Command, Entry, FileKind, Heat, HotList, LogPosition, Object, Outcome, RequestId,
    TimeWindow, Timestamp, UploadId, VideoFormat, VideoId,
};

const MOST: u8 = HotList::MOST_VIDEOS as u8;

fn video_id(video: u8) -> VideoId {
    VideoId::from_bytes([video; 16])
}

/// The metadata log. Every write is a new request.
#[derive(Default)]
struct Log {
    state: State,
    position: u64,
}

impl Log {
    /// Videos 0, 1 and so on. None of them has been processed.
    fn with_videos(count: u8) -> Self {
        let mut log = Self::default();
        for video in 0..count {
            log.commit(video);
        }
        log
    }

    fn write(&mut self, command: Command) -> Outcome {
        self.position += 1;
        let entry = Entry {
            request_id: RequestId::from_bytes(u128::from(self.position).to_be_bytes()),
            proposed_at: Timestamp::from_millis(self.position),
            command,
        };
        video_meta::apply(&mut self.state, LogPosition::new(self.position), entry)
    }

    fn commit(&mut self, video: u8) {
        self.commit_as(video, FileKind::Video(VideoFormat::Mp4));
    }

    fn commit_as(&mut self, video: u8, kind: FileKind) {
        let upload_id = UploadId::from_bytes([video; 16]);
        self.write(Command::OpenUpload {
            upload_id,
            deadline: Timestamp::from_millis(u64::MAX),
        });
        let committed = self.write(Command::CommitVideo {
            upload_id,
            video_id: video_id(video),
            title: format!("Video {video}"),
            name: "talk.mp4".into(),
            media_type: "video/mp4".into(),
            kind,
            object: Object::new(1, 1, vec![ChunkId::of(&[video])]).unwrap(),
            first_job: None,
            owner: None,
        });
        assert_eq!(committed, Outcome::VideoCommitted(video_id(video)));
    }

    fn delete(&mut self, video: u8) {
        let deleted = self.write(Command::DeleteVideo {
            video_id: video_id(video),
        });
        assert_eq!(deleted, Outcome::VideoDeleted(video_id(video)));
    }

    fn set(&mut self, video: u8, heat: Heat, window: u64) -> Outcome {
        self.write(Command::SetHot {
            video_id: video_id(video),
            heat,
            window: TimeWindow::new(window),
        })
    }

    fn hot(&self) -> BTreeSet<VideoId> {
        self.state.hot_list().videos
    }
}

/// The number of the video, what it turned, and the window.
type Decision = (u8, Heat, u64);

/// At most one for each video and window, in order.
fn decisions() -> impl Strategy<Value = Vec<Decision>> {
    let heat = prop_oneof![Just(Heat::Hot), Just(Heat::Cool)];
    let decisions = prop::collection::btree_map((0..5_u8, 0..8_u64), heat, 0..30);
    decisions.prop_map(|decisions| {
        let decisions = decisions.into_iter();
        decisions
            .map(|((video, window), heat)| (video, heat, window))
            .collect()
    })
}

/// Every decision arrives at least once, in any order.
fn arrivals() -> impl Strategy<Value = (Vec<Decision>, Vec<Decision>)> {
    decisions().prop_flat_map(|decisions| {
        let repeats = subsequence(decisions.clone(), 0..=decisions.len());
        let arrivals = repeats.prop_flat_map({
            let decisions = decisions.clone();
            move |repeats| Just([decisions.clone(), repeats].concat()).prop_shuffle()
        });
        (Just(decisions), arrivals)
    })
}

proptest! {
    #[test]
    fn the_latest_window_decides_in_any_order((decisions, arrivals) in arrivals()) {
        let mut log = Log::with_videos(5);
        for (video, heat, window) in arrivals {
            log.set(video, heat, window);
        }
        let last: BTreeMap<_, _> = decisions
            .into_iter()
            .map(|(video, heat, window)| ((video, window), heat))
            .map(|((video, _), heat)| (video, heat))
            .collect();
        let hot = last.into_iter().filter(|(_, heat)| *heat == Heat::Hot);
        prop_assert_eq!(log.hot(), hot.map(|(video, _)| video_id(video)).collect());
    }
}

#[test]
fn only_a_change_gives_the_lists_a_new_version() {
    use Heat::{Cool, Hot};
    let mut log = Log::with_videos(1);
    for (heat, window, outcome, changes) in [
        (Cool, 1, Outcome::HeatSet, false),
        (Hot, 2, Outcome::HeatSet, true),
        (Hot, 2, Outcome::HeatSet, false),
        (Cool, 2, Outcome::OutdatedWindow, false),
        (Cool, 1, Outcome::OutdatedWindow, false),
        (Hot, 5, Outcome::HeatSet, false),
        (Cool, 4, Outcome::OutdatedWindow, false),
        (Cool, 6, Outcome::HeatSet, true),
        (Hot, 6, Outcome::OutdatedWindow, false),
    ] {
        let case = format!("{heat:?} in window {window}");
        let before = [log.state.hot_list().version, log.state.last_video_change()];
        assert_eq!(log.set(0, heat, window), outcome, "{case}");
        let after = [log.state.hot_list().version, log.state.last_video_change()];
        let expected = if changes {
            [LogPosition::new(log.position); 2]
        } else {
            before
        };
        assert_eq!(after, expected, "{case}");
    }
}

#[test]
fn a_file_that_is_no_video_never_turns_hot() {
    let mut log = Log::with_videos(1);
    log.commit_as(1, FileKind::Other);
    let before = log.state.hot_list();
    for heat in [Heat::Hot, Heat::Cool] {
        assert_eq!(log.set(1, heat, 1), Outcome::NoSuchVideo);
    }
    assert_eq!(log.state.hot_list(), before);
    let snapshot = serde_json::to_value(&log.state).unwrap();
    assert_eq!(snapshot["heat"]["decisions"], serde_json::json!({}));
}

#[test]
fn at_most_20_videos_are_hot() {
    let mut log = Log::with_videos(MOST + 2);
    for video in 0..MOST {
        assert_eq!(log.set(video, Heat::Hot, 5), Outcome::HeatSet);
    }
    let full = log.state.hot_list();
    assert_eq!(full.videos.len(), 20);
    assert_eq!(log.set(MOST, Heat::Hot, 5), Outcome::HotListFull);
    assert_eq!(
        log.set(0, Heat::Hot, 6),
        Outcome::HeatSet,
        "it is hot already"
    );
    assert_eq!(log.state.hot_list(), full);

    // The refusal leaves no window behind.
    log.set(0, Heat::Cool, 7);
    assert_eq!(log.set(MOST, Heat::Hot, 5), Outcome::HeatSet);
    assert_eq!(log.set(MOST + 1, Heat::Hot, 5), Outcome::HotListFull);
    log.delete(1);
    assert_eq!(log.set(MOST + 1, Heat::Hot, 5), Outcome::HeatSet);
    assert_eq!(log.hot(), (2..MOST + 2).map(video_id).collect());
}

#[test]
fn a_deleted_video_leaves_the_hot_list_in_the_same_entry() {
    let mut log = Log::with_videos(2);
    log.set(0, Heat::Hot, 9);
    log.set(1, Heat::Cool, 9);
    let before = log.state.hot_list();
    log.delete(1);
    assert_eq!(log.state.hot_list(), before);
    log.delete(0);
    let expected = HotList {
        version: LogPosition::new(log.position),
        videos: BTreeSet::new(),
    };
    assert_eq!(log.state.hot_list(), expected);
    assert_eq!(log.set(0, Heat::Hot, 10), Outcome::NoSuchVideo);
    assert_eq!(log.state.hot_list(), expected);

    // Nothing is left of it, not even its last window.
    let snapshot = serde_json::to_value(&log.state).unwrap();
    assert_eq!(snapshot["heat"]["decisions"], serde_json::json!({}));
}
