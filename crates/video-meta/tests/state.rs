#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{collections::BTreeSet, time::Duration};

use proptest::prelude::*;
use video_meta::State;
use video_types::{
    AudioFormat, ChunkId, ClusterId, Command, CommandSet, Encoded, Entry, Epoch, EventNumber,
    FailureDomain, FileKind, Heat, InstanceId, Job, JobId, JobOutput, LeaseToken, LogPosition,
    MapChange, Node, NodeId, NodeState, Object, ObjectId, Outcome, OwnerHash, RequestId,
    RequeueReason, Segment, Task, TimeWindow, Timestamp, ToolVersion, Upload, UploadId,
    VideoFormat, VideoId, WorkerId,
};

/// What nodes have in their logs, one entry per line.
const STORED: &str = include_str!("entries.jsonl");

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

/// Every video has the same original as nine others.
fn original(video: u8) -> Object {
    Object::new(1, 1, vec![ChunkId::of(&[video % 10])]).unwrap()
}

fn first_job(video: u8) -> Job {
    Job::new(original(video).id(), ToolVersion::current(), Task::Probe)
}

/// Some originals belong to a video and to another file, some only to videos and one to no video.
fn kind(video: u8) -> FileKind {
    if video % 10 == 9 {
        FileKind::Other
    } else if video % 4 == 3 {
        FileKind::Audio(AudioFormat::M4a)
    } else {
        FileKind::Video(VideoFormat::Mp4)
    }
}

/// Every third video has none.
fn owner(video: u8) -> Option<OwnerHash> {
    (!video.is_multiple_of(3)).then(|| OwnerHash::from_bytes([video; 32]))
}

fn commit(upload: u8, video: u8) -> Command {
    Command::CommitVideo {
        upload_id: upload_id(upload),
        video_id: video_id(video),
        // Two uploads never make the same video.
        title: format!("Video {video} of upload {upload}"),
        name: "talk.mp4".into(),
        media_type: "video/mp4".into(),
        kind: kind(video),
        object: original(video),
        first_job: Job::first(kind(video), original(video).id(), ToolVersion::current()),
        owner: owner(video),
    }
}

fn delete(video: u8) -> Command {
    Command::DeleteVideo {
        video_id: video_id(video),
    }
}

fn set_node(epoch: u64, number: u64, instance: u64) -> Command {
    Command::UpdateClusterMap {
        epoch: Epoch::new(epoch),
        change: MapChange::SetNode {
            node_id: NodeId::new(number),
            node: node(instance),
        },
    }
}

fn node(instance: u64) -> Node {
    Node {
        instance_id: InstanceId::from(instance),
        address: format!("node-{instance}:7000"),
        capacity: 1_000,
        failure_domain: FailureDomain::new("rack-1"),
        state: NodeState::Up,
        commands: CommandSet::NEWEST,
    }
}

fn opened(id: u8, deadline: Timestamp) -> Outcome {
    Outcome::UploadOpened(Upload {
        id: upload_id(id),
        deadline,
    })
}

fn start(video: u8) -> Command {
    Command::StartProcessing {
        original: original(video).id(),
        first_job: first_job(video),
    }
}

fn grant(video: u8, deadline: Timestamp) -> Command {
    Command::GrantLease {
        job_id: first_job(video).id,
        worker: WorkerId::from_bytes([video; 16]),
        deadline,
    }
}

fn complete(video: u8, token: u64) -> Command {
    Command::CompleteJob {
        job_id: first_job(video).id,
        token: LeaseToken::new(token),
        output: JobOutput::Refused("no index".into()),
        next_jobs: Vec::new(),
    }
}

fn requeue(video: u8, token: u64, reason: RequeueReason) -> Command {
    Command::RequeueJob {
        job_id: first_job(video).id,
        token: LeaseToken::new(token),
        reason,
        not_before: at(1),
    }
}

fn set_hot(video: u8, heat: Heat, window: u64) -> Command {
    Command::SetHot {
        video_id: video_id(video),
        heat,
        window: TimeWindow::new(window),
    }
}

fn mark(cluster: u8, position: u64, place: u32) -> Command {
    Command::MarkPublished {
        cluster: ClusterId::from_bytes([cluster; 16]),
        through: EventNumber {
            position: LogPosition::new(position),
            place,
        },
    }
}

fn heats() -> impl Strategy<Value = Heat> {
    prop_oneof![Just(Heat::Hot), Just(Heat::Cool)]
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
        (0..20_u8).prop_map(delete),
        (0..10_u8).prop_map(start),
        (0..10_u8, times()).prop_map(|(video, deadline)| grant(video, deadline)),
        (0..10_u8, 0..10_u64).prop_map(|(video, token)| complete(video, token)),
        (0..10_u8, 0..10_u64).prop_map(|(video, token)| requeue(video, token, RequeueReason::Lost)),
        (0..20_u8, heats(), 0..6_u64)
            .prop_map(|(video, heat, window)| set_hot(video, heat, window)),
        (0..6_u64, 0..4_u64, 0..4_u64)
            .prop_map(|(epoch, number, instance)| set_node(epoch, number, instance)),
        (0..2_u8, 0..60_u64, 0..2_u32)
            .prop_map(|(cluster, position, place)| mark(cluster, position, place)),
    ];
    let entry =
        (0..30_u8, times(), command).prop_map(|(id, time, command)| entry(id, time, command));
    prop::collection::vec(entry, 0..60)
}

/// For a test where the position in the log makes no difference.
fn apply(state: &mut State, entry: Entry) -> Outcome {
    video_meta::apply(state, LogPosition::default(), entry)
}

fn positions(log: &[Entry]) -> impl Iterator<Item = (LogPosition, Entry)> {
    (1..).map(LogPosition::new).zip(log.iter().cloned())
}

fn replay(log: &[Entry]) -> (State, Vec<Outcome>) {
    let mut state = State::default();
    let outcomes = positions(log)
        .map(|(position, entry)| video_meta::apply(&mut state, position, entry))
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
        for (position, entry) in positions(&log) {
            let outcome = video_meta::apply(&mut state, position, entry.clone());
            let before = state.clone();
            let later = LogPosition::new(position.get() + 1);
            prop_assert_eq!(video_meta::apply(&mut state, later, entry), outcome);
            prop_assert_eq!(&state, &before);
        }
    }

    #[test]
    fn the_state_knows_where_a_video_last_changed(log in logs()) {
        let (mut state, mut last_change) = (State::default(), LogPosition::default());
        for (position, entry) in positions(&log) {
            let known = |state: &State| {
                (state.videos(), state.all_processing(), state.hot_list().videos)
            };
            let (before, hot_before) = (known(&state), state.hot_list());
            video_meta::apply(&mut state, position, entry);
            if known(&state) != before {
                last_change = position;
            }
            prop_assert_eq!(state.last_video_change(), last_change);
            let hot = state.hot_list();
            let is_same = hot.videos == hot_before.videos;
            let version = if is_same { hot_before.version } else { position };
            prop_assert_eq!(hot.version, version);
            prop_assert!(hot.videos.iter().all(|id| state.video(*id).is_some()));
        }
    }

    #[test]
    fn only_videos_have_records_and_jobs(log in logs()) {
        let mut state = State::default();
        for (position, entry) in positions(&log) {
            video_meta::apply(&mut state, position, entry);
            let mut originals = BTreeSet::new();
            for file in state.videos() {
                prop_assert_eq!(state.processing(file.id).is_some(), file.kind.is_video());
                if file.kind.is_video() {
                    originals.insert(file.original.id());
                }
            }
            prop_assert_eq!(state.all_processing().len(), originals.len());
            for queued in state.jobs() {
                let video = state.oldest_video_of(queued.job.original);
                prop_assert!(video.is_some_and(|video| video.kind.is_video()));
            }
        }
    }

    #[test]
    fn only_videos_turn_hot(log in logs()) {
        let mut state = State::default();
        for (position, entry) in positions(&log) {
            video_meta::apply(&mut state, position, entry);
            for id in state.hot_list().videos {
                prop_assert!(state.video(id).is_some_and(|video| video.kind.is_video()));
            }
        }
    }

    #[test]
    fn a_committed_video_stays_unless_someone_deletes_it(log in logs()) {
        let (state, outcomes) = replay(&log);
        for number in 0..20 {
            let id = video_id(number);
            let exists = state.video(id).is_some();
            let committed = outcomes.contains(&Outcome::VideoCommitted(id));
            prop_assert!(committed || !exists);
            if let Some(video) = state.video(id) {
                prop_assert_eq!(video.owner, owner(number));
            }
            if !log.iter().any(|entry| entry.command == delete(number)) {
                prop_assert_eq!(exists, committed);
            }
        }
    }

    #[test]
    fn a_state_from_a_snapshot_goes_on_as_if_it_had_replayed_the_log(
        log in logs(),
        split in any::<prop::sample::Index>(),
    ) {
        let split = split.index(log.len() + 1);
        let snapshot = serde_json::to_vec(&replay(&log[..split]).0).unwrap();
        let mut state = serde_json::from_slice::<State>(&snapshot).unwrap();
        for (position, entry) in positions(&log).skip(split) {
            video_meta::apply(&mut state, position, entry);
        }
        prop_assert_eq!(state, replay(&log).0);
    }

    #[test]
    fn every_change_to_the_cluster_map_starts_a_new_epoch(log in logs()) {
        let mut state = State::default();
        for entry in log {
            let before = state.cluster_map().clone();
            apply(&mut state, entry);
            let after = state.cluster_map();
            let next = if *after == before { before.epoch } else { before.epoch.next() };
            prop_assert_eq!(after.epoch, next);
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
    let title = &state.video(video_id(1)).unwrap().title;
    assert_eq!(title, "Video 1 of upload 1");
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

#[test]
fn a_deleted_video_does_not_come_back_with_a_repeated_commit() {
    let mut state = State::default();
    apply(&mut state, entry(1, at(0), open(1, at(12))));
    apply(&mut state, entry(2, at(1), commit(1, 1)));
    let deleted = Outcome::VideoDeleted(video_id(1));
    assert_eq!(apply(&mut state, entry(3, at(1), delete(1))), deleted);
    assert_eq!(
        apply(&mut state, entry(4, at(1), delete(1))),
        Outcome::NoSuchVideo
    );
    assert_eq!(
        apply(&mut state, entry(5, at(1), commit(1, 2))),
        Outcome::VideoCommitted(video_id(1))
    );
    assert_eq!(state.videos(), []);
}

#[test]
fn two_changes_to_the_same_cluster_map_cannot_both_apply() {
    let mut state = State::default();
    let [first, second] = [1, 2].map(Epoch::new);
    for (request, change, expected) in [
        (1, set_node(0, 1, 11), Outcome::ClusterMapUpdated(first)),
        (2, set_node(0, 2, 12), Outcome::WrongEpoch(first)),
        (3, set_node(1, 2, 12), Outcome::ClusterMapUpdated(second)),
        (4, set_node(3, 1, 13), Outcome::WrongEpoch(second)),
    ] {
        assert_eq!(apply(&mut state, entry(request, at(0), change)), expected);
    }
    let map = state.cluster_map();
    assert_eq!(map.epoch, second);
    let nodes = [(NodeId::new(1), node(11)), (NodeId::new(2), node(12))];
    assert_eq!(map.nodes, nodes.into());
}

/// If this fails, a node can no longer read the log it already has.
#[test]
fn entries_are_still_written_and_read_as_before() {
    let entries = [
        entry(
            1,
            Timestamp::from_millis(1_800_000_000_000),
            open(0xa1, Timestamp::from_millis(1_800_043_200_000)),
        ),
        entry(
            2,
            Timestamp::from_millis(1_800_000_060_000),
            Command::CommitVideo {
                upload_id: upload_id(0xa1),
                video_id: video_id(0xb2),
                title: "Größe \"1\"".into(),
                name: "talk.mp4".into(),
                media_type: "video/mp4".into(),
                kind: FileKind::Video(VideoFormat::Mp4),
                object: Object::new(5, 4, vec![ChunkId::of(b"data"), ChunkId::of(b"s")]).unwrap(),
                first_job: None,
                owner: None,
            },
        ),
        entry(
            3,
            Timestamp::from_millis(1_800_000_120_000),
            Command::GrantLease {
                job_id: JobId::from_bytes([0xc3; 32]),
                worker: WorkerId::from_bytes([0xd4; 16]),
                deadline: Timestamp::from_millis(1_800_043_320_000),
            },
        ),
        entry(
            4,
            Timestamp::from_millis(1_800_000_180_000),
            Command::CompleteJob {
                job_id: JobId::from_bytes([0xc3; 32]),
                token: LeaseToken::new(7),
                output: JobOutput::Encoded(Encoded {
                    init: ChunkId::of(b"init"),
                    codec: "avc1.4d401e".into(),
                    segments: vec![Segment {
                        chunk: ChunkId::of(b"segment"),
                        size: 7,
                        duration_micros: 6_006_000,
                    }],
                }),
                next_jobs: Vec::new(),
            },
        ),
        entry(
            5,
            Timestamp::from_millis(1_800_000_240_000),
            Command::RequeueJob {
                job_id: JobId::from_bytes([0xc3; 32]),
                token: LeaseToken::new(7),
                reason: RequeueReason::Failed("no \"index\"".into()),
                not_before: Timestamp::from_millis(1_800_000_250_000),
            },
        ),
        entry(
            6,
            Timestamp::from_millis(1_800_000_300_000),
            Command::StartProcessing {
                original: ObjectId::from_bytes([0xe5; 32]),
                first_job: Job {
                    id: JobId::from_bytes([0xc3; 32]),
                    original: ObjectId::from_bytes([0xe5; 32]),
                    tool: ToolVersion::new("ffmpeg 7.1.6, recipe 1"),
                    task: Task::Probe,
                },
            },
        ),
        entry(
            7,
            Timestamp::from_millis(1_800_000_360_000),
            set_hot(0xb2, Heat::Hot, 180_000_036),
        ),
        entry(
            8,
            Timestamp::from_millis(1_800_000_420_000),
            mark(0xf6, 7, 1),
        ),
        entry(
            9,
            Timestamp::from_millis(1_800_000_480_000),
            Command::CommitVideo {
                upload_id: upload_id(0xa2),
                video_id: video_id(0xb3),
                title: "Talk".into(),
                name: "talk.mp4".into(),
                media_type: "video/mp4".into(),
                kind: FileKind::Video(VideoFormat::Mp4),
                object: Object::new(4, 4, vec![ChunkId::of(b"data")]).unwrap(),
                first_job: None,
                owner: Some(OwnerHash::from_bytes([0x17; 32])),
            },
        ),
    ];
    let written: String = entries
        .iter()
        .map(|entry| serde_json::to_string(entry).unwrap() + "\n")
        .collect();
    assert_eq!(written, STORED);
    let read = STORED.lines().map(serde_json::from_str::<Entry>);
    assert_eq!(read.map(Result::unwrap).collect::<Vec<_>>(), entries);
}
