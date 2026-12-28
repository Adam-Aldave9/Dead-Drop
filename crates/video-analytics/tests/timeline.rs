#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use video_analytics::Timeline;
use video_types::{
    ClusterEvent, ClusterId, Event, EventNumber, LogPosition, Logged, NodeId, Offset, Record,
    Timestamp,
};

fn event(position: u64, place: u32) -> Logged<ClusterEvent> {
    event_of(1, position, place)
}

fn event_of(cluster: u8, position: u64, place: u32) -> Logged<ClusterEvent> {
    Logged {
        cluster: ClusterId::from_bytes([cluster; 16]),
        number: EventNumber {
            position: LogPosition::new(position),
            place,
        },
        at: Timestamp::from_millis(position),
        change: ClusterEvent::NodeDown {
            node: NodeId::new(u64::from(place)),
        },
    }
}

fn read(timeline: &mut Timeline, offset: u64, event: &Logged<ClusterEvent>) {
    timeline.apply(&Record {
        offset: Offset::new(offset),
        time: Timestamp::from_millis(0),
        event: event.to_bytes().unwrap(),
    });
}

#[test]
fn an_event_that_comes_again_is_there_once() {
    let mut timeline = Timeline::default();
    let events = [event(3, 0), event(3, 1), event(8, 0)];
    for (offset, number) in [0, 1, 0, 1, 2, 1, 2].into_iter().enumerate() {
        read(&mut timeline, offset as u64, &events[number]);
    }
    assert!(timeline.events().eq(&events));
    assert_eq!(timeline.next(), Offset::new(7));

    for (offset, event) in (0..).zip(&events) {
        read(&mut timeline, offset, event);
    }
    assert!(timeline.events().eq(&events));
    assert_eq!(timeline.next(), Offset::new(3));
}

/// The metadata was lost, but the log was not.
#[test]
fn the_timeline_starts_again_with_a_new_cluster() {
    let mut timeline = Timeline::default();
    let old = [event_of(1, 3, 0), event_of(1, 8, 0)];
    let new = [event_of(2, 2, 0), event_of(2, 5, 0)];
    let events: Vec<_> = old.iter().chain(&new).collect();
    for (offset, event) in (0..).zip(&events) {
        read(&mut timeline, offset, event);
    }
    assert!(timeline.events().eq(&new));
    read(&mut timeline, 4, &new[0]);
    assert!(timeline.events().eq(&new));

    for (offset, event) in (0..).zip(&events) {
        read(&mut timeline, offset, event);
    }
    assert!(timeline.events().eq(&new));
}

#[test]
fn only_the_last_thousand_events_stay() {
    let mut timeline = Timeline::default();
    for position in 0..1_500 {
        read(&mut timeline, position, &event(position, 0));
    }
    let positions = timeline.events().map(|event| event.number.position.get());
    assert!(positions.eq(500..1_500));
}

#[test]
fn an_unreadable_event_is_counted_and_skipped() {
    let mut timeline = Timeline::default();
    timeline.apply(&Record {
        offset: Offset::new(4),
        time: Timestamp::from_millis(0),
        event: r#"{"version":2,"event":{}}"#.into(),
    });
    assert_eq!(timeline.unreadable(), 1);
    assert_eq!(timeline.next(), Offset::new(5));
    assert_eq!(timeline.events().count(), 0);
}
