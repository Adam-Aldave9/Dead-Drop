//! Which entries make events, and how long the outbox keeps them. `jobs.rs` has those of jobs.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::time::Duration;

use video_meta::{LogEvent, State};
use video_types::{
    ChunkId, ClusterEvent, ClusterId, Command, CommandSet, Entry, EventNumber, FailureDomain,
    FileKind, Heat, InstanceId, LogPosition, MapChange, Node, NodeId, NodeState, Object, Outcome,
    RequestId, TimeWindow, Timestamp, UploadId, VideoEvent, VideoFormat, VideoId,
};

const CLUSTER: ClusterId = ClusterId::from_bytes([1; 16]);
const OTHER: ClusterId = ClusterId::from_bytes([2; 16]);
const NODE: NodeId = NodeId::new(3);
const MOST: u64 = 10_000;

fn number(position: u64, place: u32) -> EventNumber {
    EventNumber {
        position: LogPosition::new(position),
        place,
    }
}

fn file() -> Object {
    Object::new(1, 1, vec![ChunkId::of(b"talk")]).unwrap()
}

fn video(id: u8) -> VideoId {
    VideoId::from_bytes([id; 16])
}

fn node(instance: u64, state: NodeState) -> Node {
    Node {
        instance_id: InstanceId::from(instance),
        address: "node-3:7000".into(),
        capacity: 1_000,
        failure_domain: FailureDomain::new("rack-1"),
        state,
        commands: CommandSet::NEWEST,
    }
}

/// Every write is a new request.
struct Log {
    state: State,
    position: u64,
    /// The answers of the state are forgotten after 12 hours, so a day keeps it small.
    between_entries: Duration,
}

impl Log {
    fn new() -> Self {
        Self {
            state: State::default(),
            position: 0,
            between_entries: Duration::from_secs(1),
        }
    }

    fn with_events() -> Self {
        let mut log = Self::new();
        log.mark(CLUSTER, EventNumber::default());
        log
    }

    fn write(&mut self, command: Command) -> Outcome {
        self.position += 1;
        let entry = Entry {
            request_id: RequestId::from_bytes(u128::from(self.position).to_be_bytes()),
            proposed_at: self.state.now().saturating_add(self.between_entries),
            command,
        };
        video_meta::apply(&mut self.state, LogPosition::new(self.position), entry)
    }

    fn mark(&mut self, cluster: ClusterId, through: EventNumber) {
        let marked = self.write(Command::MarkPublished { cluster, through });
        assert_eq!(marked, Outcome::EventsMarked);
    }

    fn open(&mut self, upload: u8) {
        self.write(Command::OpenUpload {
            upload_id: UploadId::from_bytes([upload; 16]),
            deadline: Timestamp::from_millis(u64::MAX),
        });
    }

    fn commit(&mut self, upload: u8) -> Outcome {
        self.write(Command::CommitVideo {
            upload_id: UploadId::from_bytes([upload; 16]),
            video_id: video(upload),
            title: "Talk".into(),
            name: "talk.mp4".into(),
            media_type: "video/mp4".into(),
            kind: FileKind::Video(VideoFormat::Mp4),
            object: file(),
            first_job: None,
            owner: None,
        })
    }

    fn save(&mut self, upload: u8) {
        self.open(upload);
        assert_eq!(self.commit(upload), Outcome::VideoCommitted(video(upload)));
    }

    fn delete(&mut self, id: u8) -> Outcome {
        self.write(Command::DeleteVideo {
            video_id: video(id),
        })
    }

    fn turn(&mut self, id: u8, heat: Heat, window: u64) -> Outcome {
        self.write(Command::SetHot {
            video_id: video(id),
            heat,
            window: TimeWindow::new(window),
        })
    }

    fn set_node(&mut self, node: Node) {
        let change = MapChange::SetNode {
            node_id: NODE,
            node,
        };
        let epoch = self.state.cluster_map().epoch;
        self.write(Command::UpdateClusterMap { epoch, change });
    }

    fn numbers(&self) -> Vec<EventNumber> {
        let events = self.state.outbox().events();
        events.map(|event| event.number).collect()
    }

    /// The last entry has made these events and no others.
    #[track_caller]
    fn made<const N: usize>(&self, expected: [LogEvent; N]) {
        let events = self.state.outbox().events();
        let new = events.filter(|event| event.number.position.get() == self.position);
        let mut made = Vec::new();
        for (place, event) in (0..).zip(new) {
            assert_eq!(event.cluster, CLUSTER);
            assert_eq!(event.number, number(self.position, place));
            assert_eq!(event.at, self.state.now());
            made.push(event.change);
        }
        assert_eq!(made, expected);
    }
}

#[test]
fn a_video_makes_an_event_whenever_it_really_changes() {
    let saved = LogEvent::Video(VideoEvent::Saved {
        video: video(1),
        original: file().id(),
    });
    let deleted = LogEvent::Video(VideoEvent::Deleted { video: video(1) });
    let hot = LogEvent::Cluster(ClusterEvent::VideoHot { video: video(1) });
    let cool = LogEvent::Cluster(ClusterEvent::VideoCool { video: video(1) });

    let mut log = Log::with_events();
    log.commit(1);
    log.made([]);
    log.open(1);
    log.made([]);
    log.commit(1);
    log.made([saved]);
    assert_eq!(log.commit(1), Outcome::VideoCommitted(video(1)));
    log.made([]);

    log.turn(1, Heat::Hot, 5);
    log.made([hot]);
    log.turn(1, Heat::Hot, 6);
    log.made([]);
    assert_eq!(log.turn(1, Heat::Cool, 4), Outcome::OutdatedWindow);
    log.made([]);
    log.turn(1, Heat::Cool, 7);
    log.made([cool]);
    log.turn(1, Heat::Hot, 8);
    log.delete(1);
    log.made([deleted, cool]);

    assert_eq!(log.delete(1), Outcome::NoSuchVideo);
    log.made([]);
    assert_eq!(log.turn(1, Heat::Hot, 9), Outcome::NoSuchVideo);
    log.made([]);
    log.open(1);
    log.commit(1);
    log.delete(1);
    log.made([deleted]);
}

#[test]
fn a_node_makes_an_event_when_it_comes_goes_or_loses_its_disk() {
    let node_id = NODE;
    let [added, down, back, new_disk] = [
        ClusterEvent::NodeAdded { node: node_id },
        ClusterEvent::NodeDown { node: node_id },
        ClusterEvent::NodeBack { node: node_id },
        ClusterEvent::DiskReplaced { node: node_id },
    ]
    .map(LogEvent::Cluster);

    let mut log = Log::with_events();
    log.set_node(node(1, NodeState::Up));
    log.made([added]);
    log.set_node(Node {
        address: "elsewhere:7000".into(),
        capacity: 2_000,
        failure_domain: FailureDomain::new("rack-2"),
        commands: CommandSet::FILES,
        ..node(1, NodeState::Up)
    });
    log.made([]);

    log.set_node(node(1, NodeState::Down));
    log.made([down]);
    log.set_node(node(1, NodeState::Down));
    log.made([]);
    log.set_node(node(1, NodeState::Up));
    log.made([back]);
    log.set_node(node(2, NodeState::Up));
    log.made([new_disk]);
    log.set_node(node(2, NodeState::Down));
    log.set_node(node(3, NodeState::Up));
    log.made([new_disk, back]);

    let change = MapChange::SetNode {
        node_id,
        node: node(3, NodeState::Down),
    };
    let epoch = video_types::Epoch::default();
    let refused = log.write(Command::UpdateClusterMap { epoch, change });
    assert!(matches!(refused, Outcome::WrongEpoch(_)));
    log.made([]);
}

/// Without Kafka, nobody would ever take them out.
#[test]
fn no_event_is_kept_before_the_first_mark() {
    let mut log = Log::new();
    log.save(1);
    assert_eq!(log.state.outbox().cluster(), None);
    log.mark(CLUSTER, EventNumber::default());
    assert_eq!(log.state.outbox().cluster(), Some(CLUSTER));
    assert_eq!(log.numbers(), []);
    log.save(2);
    assert_eq!(log.numbers(), [number(log.position, 0)]);
}

#[test]
fn a_mark_takes_out_the_events_up_to_its_number() {
    let mut log = Log::with_events();
    log.save(1);
    log.turn(1, Heat::Hot, 1);
    log.delete(1);
    let all = [number(3, 0), number(4, 0), number(5, 0), number(5, 1)];
    assert_eq!(log.numbers(), all);

    log.mark(CLUSTER, EventNumber::default());
    assert_eq!(log.numbers(), all);
    log.mark(CLUSTER, number(5, 0));
    assert_eq!(log.numbers(), all[3..]);
    log.mark(CLUSTER, number(4, 0));
    assert_eq!(log.numbers(), all[3..]);

    log.save(2);
    let later = number(log.position, 0);
    for _ in 0..2 {
        log.mark(CLUSTER, number(5, 1));
        assert_eq!(log.numbers(), [later]);
    }
    assert_eq!(log.state.outbox().dropped(), 0);
}

#[test]
fn the_next_event_is_found_by_its_number() {
    let mut log = Log::with_events();
    let next = |log: &Log, last| {
        let next = log.state.outbox().after(last);
        next.map(|event| event.number)
    };
    assert_eq!(log.state.outbox().oldest(), None);
    assert_eq!(next(&log, EventNumber::default()), None);
    log.save(1);
    log.turn(1, Heat::Hot, 1);
    log.delete(1);

    let all = [number(3, 0), number(4, 0), number(5, 0), number(5, 1)];
    let mut last = EventNumber::default();
    for number in all {
        assert_eq!(next(&log, last), Some(number));
        last = number;
    }
    assert_eq!(next(&log, last), None);
    assert_eq!(next(&log, number(3, 7)), Some(number(4, 0)));

    let oldest = |log: &Log| log.state.outbox().oldest().map(|event| event.number);
    assert_eq!(
        (oldest(&log), log.state.outbox().waiting()),
        (Some(all[0]), 4)
    );
    log.mark(CLUSTER, number(5, 0));
    assert_eq!(
        (oldest(&log), log.state.outbox().waiting()),
        (Some(all[3]), 1)
    );
    assert_eq!(next(&log, EventNumber::default()), Some(all[3]));
}

/// Two leaders can each send a first mark.
#[test]
fn only_the_first_mark_of_all_names_the_cluster() {
    let mut log = Log::with_events();
    log.save(1);
    let before = log.state.outbox().clone();
    log.mark(OTHER, EventNumber::default());
    log.mark(OTHER, number(u64::MAX, 0));
    assert_eq!(log.state.outbox(), &before);
}

/// The leader marks up to once a second, and answers stay for 12 hours.
#[test]
fn the_state_does_not_remember_marks() {
    let mut log = Log::with_events();
    log.between_entries = Duration::ZERO;
    log.save(1);
    log.mark(CLUSTER, EventNumber::default());
    let before = log.state.clone();
    for _ in 0..100 {
        log.mark(CLUSTER, EventNumber::default());
    }
    assert_eq!(log.state, before);
}

#[test]
fn a_full_outbox_drops_its_oldest_events() {
    let mut log = Log::with_events();
    log.save(1);
    log.between_entries = Duration::from_hours(24);
    let turns = [Heat::Hot, Heat::Cool].into_iter().cycle();
    let first = log.position;
    for (window, heat) in (1..MOST).zip(turns) {
        log.turn(1, heat, window);
    }
    let positions = |from, to| (from..=to).map(|position| number(position, 0));
    assert!(log.numbers().into_iter().eq(positions(first, log.position)));
    assert_eq!(log.numbers().len() as u64, MOST);
    assert_eq!(log.state.outbox().dropped(), 0);

    assert_eq!(log.turn(1, Heat::Cool, MOST), Outcome::HeatSet);
    log.turn(1, Heat::Hot, MOST + 1);
    log.delete(1);
    let last = log.position;
    let kept = positions(first + 3 + 1, last).chain([number(last, 1)]);
    assert!(log.numbers().into_iter().eq(kept));
    assert_eq!(log.numbers().len() as u64, MOST);
    assert_eq!(log.state.outbox().dropped(), 4);

    // The leader may still try to publish one of those that are gone.
    let next = log.state.outbox().after(number(first, 0)).unwrap();
    assert_eq!(next.number, number(first + 4, 0));
    log.mark(CLUSTER, number(first + 1, 0));
    assert_eq!(log.numbers().len() as u64, MOST);

    log.mark(CLUSTER, number(last, 1));
    assert_eq!(log.numbers(), []);
    assert_eq!(log.state.outbox().dropped(), 4);
}
