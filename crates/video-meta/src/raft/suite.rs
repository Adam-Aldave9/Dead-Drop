//! openraft's own tests for storage, on a real disk.

use std::{collections::BTreeSet, io, sync::Arc};

use openraft::{
    EntryPayload, Membership, StorageError,
    testing::{
        log::{ApplicationStoreBuilder, ApplicationSuite, StoreBuilder, Suite},
        log_id,
    },
};
use tempfile::TempDir;
use video_env::Env;
use video_types::{
    ChunkId, ClusterMap, Command, CommandSet, Entry, Epoch, FailureDomain, FileKind, InstanceId,
    MapChange, Node, NodeId, NodeState, Object, Outcome, RequestId, Timestamp, Upload, UploadId,
    Video, VideoFormat, VideoId,
};

use super::{LogEntry, LogStore, Member, RaftStorage, StateMachine, TypeConfig};

const UPLOAD: UploadId = UploadId::from_bytes([1; 16]);
const KEPT: VideoId = VideoId::from_bytes([2; 16]);
const DELETED: VideoId = VideoId::from_bytes([3; 16]);
const NOW: Timestamp = Timestamp::from_millis(1_000);
const LATER: Timestamp = Timestamp::from_millis(2_000);

/// The suites make up members. Outside tests, one without an address must not exist.
impl Default for Member {
    fn default() -> Self {
        Self {
            node_id: NodeId::new(0),
            address: String::new(),
        }
    }
}

struct Builder;

impl StoreBuilder<TypeConfig, LogStore, StateMachine, TempDir> for Builder {
    async fn build(&self) -> Result<(TempDir, LogStore, StateMachine), StorageError<TypeConfig>> {
        let folder = tempfile::tempdir().unwrap();
        let storage = RaftStorage::open(Env::real(), folder.path().to_owned())
            .await
            .unwrap();
        Ok((folder, storage.log, storage.state_machine))
    }
}

/// The parts of the state that a client or a node can see.
#[derive(Debug, PartialEq, Eq)]
struct Visible {
    videos: Vec<Arc<Video>>,
    upload: Option<Upload>,
    cluster_map: ClusterMap,
}

fn node() -> Node {
    Node {
        instance_id: InstanceId::from(7),
        address: "node-1:7000".into(),
        capacity: 1_000,
        failure_domain: FailureDomain::new("rack-1"),
        state: NodeState::Up,
        commands: CommandSet::NEWEST,
    }
}

fn object() -> Object {
    Object::new(4, 4, vec![ChunkId::of(b"data")]).unwrap()
}

fn open_upload(upload_id: UploadId) -> Command {
    Command::OpenUpload {
        upload_id,
        deadline: LATER,
    }
}

fn commit(upload_id: UploadId, video_id: VideoId) -> Command {
    Command::CommitVideo {
        upload_id,
        video_id,
        title: "Talk".into(),
        name: "talk.mp4".into(),
        media_type: "video/mp4".into(),
        kind: FileKind::Video(VideoFormat::Mp4),
        object: object(),
        first_job: None,
        owner: None,
    }
}

fn set_node(epoch: u64) -> Command {
    Command::UpdateClusterMap {
        epoch: Epoch::new(epoch),
        change: MapChange::SetNode {
            node_id: NodeId::new(1),
            node: node(),
        },
    }
}

/// Each command with the number of its request and the outcome it must have.
fn commands() -> Vec<(u8, Command, Outcome)> {
    let other = UploadId::from_bytes([9; 16]);
    let opened = |id| {
        Outcome::UploadOpened(Upload {
            id,
            deadline: LATER,
        })
    };
    let delete = Command::DeleteVideo { video_id: DELETED };
    vec![
        (1, open_upload(UPLOAD), opened(UPLOAD)),
        (2, commit(UPLOAD, KEPT), Outcome::VideoCommitted(KEPT)),
        (3, open_upload(other), opened(other)),
        (4, commit(other, DELETED), Outcome::VideoCommitted(DELETED)),
        (5, delete.clone(), Outcome::VideoDeleted(DELETED)),
        (5, delete.clone(), Outcome::VideoDeleted(DELETED)),
        (6, delete, Outcome::NoSuchVideo),
        (7, set_node(0), Outcome::ClusterMapUpdated(Epoch::new(1))),
        (8, set_node(0), Outcome::WrongEpoch(Epoch::new(1))),
    ]
}

impl ApplicationStoreBuilder<TypeConfig, LogStore, StateMachine, TempDir> for Builder {
    type State = Visible;

    fn entries(&self) -> Vec<LogEntry> {
        let voters = BTreeSet::from([InstanceId::from(7)]);
        let first = [
            EntryPayload::Membership(Membership::new_with_defaults(vec![voters], [])),
            EntryPayload::Blank,
        ];
        let commands = commands().into_iter().map(|(request, command, _)| {
            EntryPayload::Normal(Entry {
                request_id: RequestId::from_bytes([request; 16]),
                proposed_at: NOW,
                command,
            })
        });
        (0..)
            .zip(first.into_iter().chain(commands))
            .map(|(index, payload)| LogEntry {
                log_id: log_id::<TypeConfig>(1, InstanceId::from(7), index),
                payload,
            })
            .collect()
    }

    fn expected_responses(&self) -> Vec<Option<Outcome>> {
        let outcomes = commands().into_iter().map(|(_, _, outcome)| Some(outcome));
        [None, None].into_iter().chain(outcomes).collect()
    }

    fn expected_state(&self) -> Visible {
        let video = Video {
            id: KEPT,
            title: "Talk".into(),
            name: "talk.mp4".into(),
            media_type: "video/mp4".into(),
            kind: FileKind::Video(VideoFormat::Mp4),
            created_at: NOW,
            original: object(),
            owner: None,
        };
        Visible {
            videos: vec![Arc::new(video)],
            upload: Some(Upload {
                id: UPLOAD,
                deadline: LATER,
            }),
            cluster_map: ClusterMap {
                epoch: Epoch::new(1),
                nodes: [(NodeId::new(1), node())].into(),
            },
        }
    }

    async fn read_state(&self, state_machine: &mut StateMachine) -> io::Result<Visible> {
        Ok(state_machine.read(|state| Visible {
            videos: state.videos(),
            upload: state.upload(UPLOAD, NOW),
            cluster_map: state.cluster_map().clone(),
        }))
    }
}

#[tokio::test]
async fn openraft_accepts_the_storage() {
    Suite::test_all(Builder).await.unwrap();
}

#[tokio::test]
async fn openraft_accepts_the_state_machine() {
    ApplicationSuite::test_all(&Builder).await.unwrap();
}
