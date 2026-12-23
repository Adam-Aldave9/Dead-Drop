#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::time::Duration;

use proptest::prelude::*;
use reel_meta::{State, apply};
use reel_types::{
    ChunkId, Command, Entry, Object, Outcome, RequestId, Timestamp, Upload, UploadId, VideoId,
};

const HOUR: Duration = Duration::from_secs(60 * 60);

fn at(hours: u32) -> Timestamp {
    Timestamp::from_millis(0).saturating_add(HOUR * hours)
}

fn upload_id(id: u8) -> UploadId {
    UploadId::from_bytes([id; 16])
}

fn video_id(id: u8) -> VideoId {
    VideoId::from_bytes([id; 16])
}

fn entry(request: u8, proposed_at: Timestamp, command: Command) -> Entry {
    Entry {
        request_id: RequestId::from_bytes([request; 16]),
        proposed_at,
        command,
    }
}

fn open(id: u8, deadline: Timestamp) -> Command {
    Command::OpenUpload {
        upload_id: upload_id(id),
        deadline,
    }
}

fn commit(upload: u8, video: u8) -> Command {
    Command::CommitVideo {
        upload_id: upload_id(upload),
        video_id: video_id(video),
        title: format!("Video {video}"),
        media_type: "video/mp4".into(),
        object: Object::new(1, 1, vec![ChunkId::of(&[video])]).unwrap(),
    }
}

fn opened(id: u8, deadline: Timestamp) -> Outcome {
    Outcome::UploadOpened(Upload {
        id: upload_id(id),
        deadline,
    })
}

fn times() -> impl Strategy<Value = Timestamp> {
    prop_oneof![
        8 => (0..48_u32).prop_map(at),
        1 => any::<u64>().prop_map(Timestamp::from_millis),
        1 => Just(Timestamp::from_millis(u64::MAX)),
    ]
}

/// Few enough IDs that requests, uploads and videos often meet again.
fn logs() -> impl Strategy<Value = Vec<Entry>> {
    let command = prop_oneof![
        (0..6_u8, times()).prop_map(|(id, deadline)| open(id, deadline)),
        (0..6_u8, 0..20_u8).prop_map(|(upload, video)| commit(upload, video)),
    ];
    let entry =
        (0..30_u8, times(), command).prop_map(|(id, time, command)| entry(id, time, command));
    prop::collection::vec(entry, 0..60)
}

fn replay(log: &[Entry]) -> (State, Vec<Outcome>) {
    let mut state = State::default();
    let outcomes = log
        .iter()
        .map(|entry| apply(&mut state, entry.clone()))
        .collect();
    (state, outcomes)
}

proptest! {
    #[test]
    fn replaying_a_log_gives_identical_state(log in logs()) {
        let stored = serde_json::to_string(&log).unwrap();
        prop_assert_eq!(replay(&log), replay(&serde_json::from_str::<Vec<_>>(&stored).unwrap()));
    }

    #[test]
    fn applying_an_entry_twice_changes_nothing(log in logs()) {
        let mut state = State::default();
        for entry in log {
            let outcome = apply(&mut state, entry.clone());
            let before = state.clone();
            prop_assert_eq!(apply(&mut state, entry), outcome);
            prop_assert_eq!(&state, &before);
        }
    }

    #[test]
    fn a_video_exists_exactly_when_a_commit_said_so(log in logs()) {
        let (state, outcomes) = replay(&log);
        for id in (0..20).map(video_id) {
            let committed = outcomes.contains(&Outcome::VideoCommitted(id));
            prop_assert_eq!(state.video(id).is_some(), committed);
        }
    }
}

#[test]
fn an_upload_can_be_committed_only_before_its_deadline() {
    for (time, expected) in [
        (at(11), Outcome::VideoCommitted(video_id(1))),
        (at(12), Outcome::NoSuchUpload),
        (at(13), Outcome::NoSuchUpload),
    ] {
        let mut state = State::default();
        apply(&mut state, entry(1, at(0), open(1, at(12))));
        assert_eq!(apply(&mut state, entry(2, time, commit(1, 1))), expected);
        assert_eq!(
            apply(&mut state, entry(3, time, commit(9, 2))),
            Outcome::NoSuchUpload
        );
    }
}

#[test]
fn a_slow_clock_does_not_bring_back_an_expired_upload() {
    let mut state = State::default();
    apply(&mut state, entry(1, at(0), open(1, at(12))));
    apply(&mut state, entry(2, at(12), open(2, at(24))));
    assert_eq!(state.now(), at(12));
    assert_eq!(state.upload(upload_id(1), at(1)), None);
    assert_eq!(
        apply(&mut state, entry(3, at(1), commit(1, 1))),
        Outcome::NoSuchUpload
    );
    assert_eq!(state.now(), at(12));
}

#[test]
fn an_upload_expires_for_readers_while_no_entries_arrive() {
    let mut state = State::default();
    apply(&mut state, entry(1, at(0), open(1, at(12))));
    let upload = Upload {
        id: upload_id(1),
        deadline: at(12),
    };
    assert_eq!(state.upload(upload_id(1), at(11)), Some(upload));
    assert_eq!(state.upload(upload_id(1), at(12)), None);
}

#[test]
fn committing_an_upload_again_returns_the_same_video() {
    let mut state = State::default();
    apply(&mut state, entry(1, at(0), open(1, at(12))));
    for (request, video) in [(2, 1), (3, 2)] {
        assert_eq!(
            apply(&mut state, entry(request, at(1), commit(1, video))),
            Outcome::VideoCommitted(video_id(1))
        );
    }
    assert_eq!(state.videos().len(), 1);
    assert_eq!(state.video(video_id(1)).unwrap().title, "Video 1");
}

#[test]
fn a_repeated_request_gets_its_first_answer_for_12_hours() {
    let mut state = State::default();
    apply(&mut state, entry(1, at(0), open(1, at(12))));
    assert_eq!(
        apply(&mut state, entry(1, at(12), open(2, at(24)))),
        opened(1, at(12))
    );
    assert_eq!(
        apply(&mut state, entry(1, at(13), open(2, at(25)))),
        opened(2, at(25))
    );
}
