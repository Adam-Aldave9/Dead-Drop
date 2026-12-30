#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::fmt::Debug;

use serde_json::{Value, json};
use video_types::{
    AnalyticsId, ClusterEvent, ClusterId, Event, EventNumber, InvalidEvent, LogPosition, Logged,
    NodeId, ObjectId, Partition, PlaybackEvent, Quality, SessionId, Target, Timestamp, Topic,
    VersionNumber, VideoEvent, VideoId,
};

const VIDEO: VideoId = VideoId::from_bytes([0xaa; 16]);
const SESSION: SessionId = SessionId::from_bytes([0xbb; 16]);
const ORIGINAL: ObjectId = ObjectId::from_bytes([0xcc; 32]);
const NODE: NodeId = NodeId::new(2);

#[track_caller]
fn check<E: Event + PartialEq + Debug>(event: E, json: Value, target: Target) {
    let bytes = event.to_bytes().unwrap();
    let whole = json!({ "version": 1, "event": json });
    assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), whole);
    assert_eq!(E::from_bytes(&bytes).unwrap(), event);
    assert_eq!(event.target(), target);
}

fn logged<E>(change: E) -> Logged<E> {
    Logged {
        cluster: ClusterId::from_bytes([0xee; 16]),
        number: EventNumber {
            position: LogPosition::new(7),
            place: 1,
        },
        at: Timestamp::from_millis(5),
        change,
    }
}

/// Kafka keeps events for up to 30 days, so later versions have to read this form.
#[test]
fn playback_events_go_to_the_partition_of_their_video() {
    let (video, session) = (VIDEO, SESSION);
    let (video_text, session_text) = ("aa".repeat(16), "bb".repeat(16));
    let events = [
        (
            PlaybackEvent::SegmentSent {
                video,
                session,
                segment: 3,
                quality: Quality::new(360),
                node: NODE,
            },
            json!({ "segment_sent": {
                "video": video_text, "session": session_text, "segment": 3, "quality": 360, "node": 2,
            } }),
        ),
        (
            PlaybackEvent::SegmentPlayed {
                video,
                session,
                segment: 3,
            },
            json!({ "segment_played": {
                "video": video_text, "session": session_text, "segment": 3,
            } }),
        ),
        (
            PlaybackEvent::Started { video, session },
            json!({ "started": { "video": video_text, "session": session_text } }),
        ),
        (
            PlaybackEvent::Stall {
                video,
                session,
                segment: 3,
                millis: 400,
            },
            json!({ "stall": {
                "video": video_text, "session": session_text, "segment": 3, "millis": 400,
            } }),
        ),
        (
            PlaybackEvent::Seek {
                video,
                session,
                from: 3,
                to: 1,
            },
            json!({ "seek": {
                "video": video_text, "session": session_text, "from": 3, "to": 1,
            } }),
        ),
        (
            PlaybackEvent::Downloaded { video },
            json!({ "downloaded": { "video": video_text } }),
        ),
    ];
    for (event, json) in events {
        check(event, json, Target::Key(video_text.clone()));
    }
    let partition = Partition::new(5);
    check(
        PlaybackEvent::Tick {
            partition,
            analytics: AnalyticsId::from_bytes([0xdd; 16]),
        },
        json!({ "tick": { "partition": 5, "analytics": "dd".repeat(16) } }),
        Target::Partition(partition),
    );
}

#[test]
fn events_of_the_metadata_log_say_which_entry_they_come_from() {
    let (video, original) = ("aa".repeat(16), "cc".repeat(32));
    let cluster = "ee".repeat(16);
    let whole = |change: Value| {
        let number = json!({ "position": 7, "place": 1 });
        json!({ "cluster": cluster, "number": number, "at": 5, "change": change })
    };
    for (change, json, key) in [
        (
            VideoEvent::Saved {
                video: VIDEO,
                original: ORIGINAL,
            },
            json!({ "saved": { "video": video, "original": original } }),
            &video,
        ),
        (
            VideoEvent::VersionPublished {
                original: ORIGINAL,
                version: VersionNumber::new(2),
            },
            json!({ "version_published": { "original": original, "version": 2 } }),
            &original,
        ),
        (
            VideoEvent::ProcessingFailed { original: ORIGINAL },
            json!({ "processing_failed": { "original": original } }),
            &original,
        ),
        (
            VideoEvent::Deleted { video: VIDEO },
            json!({ "deleted": { "video": video } }),
            &video,
        ),
    ] {
        check(logged(change), whole(json), Target::Key(key.clone()));
    }

    let node = NODE;
    for (change, name) in [
        (ClusterEvent::NodeAdded { node }, "node_added"),
        (ClusterEvent::NodeDown { node }, "node_down"),
        (ClusterEvent::NodeBack { node }, "node_back"),
        (ClusterEvent::DiskReplaced { node }, "disk_replaced"),
    ] {
        let json = whole(json!({ name: { "node": 2 } }));
        check(logged(change), json, Target::Key("2".into()));
    }
    for (change, name) in [
        (ClusterEvent::VideoHot { video: VIDEO }, "video_hot"),
        (ClusterEvent::VideoCool { video: VIDEO }, "video_cool"),
    ] {
        let json = whole(json!({ name: { "video": video } }));
        check(logged(change), json, Target::Key(video.clone()));
    }
}

#[test]
fn two_events_of_one_entry_come_before_those_of_the_next() {
    let numbers = [(6, 9), (7, 0), (7, 1), (8, 0)].map(|(position, place)| EventNumber {
        position: LogPosition::new(position),
        place,
    });
    assert!(numbers.is_sorted_by(|one, next| one < next));
}

#[test]
fn an_event_from_another_version_does_not_pass_for_a_known_one() {
    type Known = Logged<ClusterEvent>;
    let event = |version: u32, change: Value| {
        let number = json!({ "position": 7, "place": 0 });
        let event = json!({
            "cluster": "ee".repeat(16), "number": number, "at": 5, "change": change, "new_field": true,
        });
        json!({ "version": version, "event": event }).to_string()
    };
    let known = json!({ "node_down": { "node": 2, "new_field": true } });
    let read = Known::from_bytes(event(1, known.clone()).as_bytes()).unwrap();
    assert_eq!(read.change, ClusterEvent::NodeDown { node: NODE });

    let other_version = Known::from_bytes(event(2, known).as_bytes());
    assert!(matches!(other_version, Err(InvalidEvent::OtherVersion(2))));
    let other_kind = event(1, json!({ "node_painted": { "node": 2 } }));
    for unreadable in [other_kind.as_str(), "", "{}", "\u{0}"] {
        let read = Known::from_bytes(unreadable.as_bytes());
        assert!(matches!(read, Err(InvalidEvent::Json(_))), "{unreadable}");
    }
}

/// Changing a name or a count here would make a second topic beside the first.
#[test]
fn topics_keep_their_names() {
    let topics = Topic::ALL.map(|topic| (topic.to_string(), topic.partition_count()));
    let expected = [
        ("playback.events", 8),
        ("video.lifecycle", 1),
        ("cluster.events", 1),
    ];
    assert_eq!(
        topics,
        expected.map(|(name, count)| (name.to_owned(), count))
    );
}
