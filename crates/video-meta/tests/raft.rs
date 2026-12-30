//! openraft on our own storage, with a group of one. `sim/tests/raft_storage.rs` breaks the
//! storage on a simulated disk.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};

use bytes::Bytes;
use openraft::{
    Config, OptionalSend, Raft, RaftNetworkFactory, RaftNetworkV2, SnapshotPolicy,
    errors::{RPCError, ReplicationClosed, StreamingError},
    network::RPCOption,
    raft::{AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse},
    type_config::alias::{AsyncRuntimeOf, SnapshotOf, VoteOf},
};
use video_env::Env;
use video_meta::{Member, RaftStorage, State, StateMachine, TypeConfig};
use video_types::{
    ChunkId, ClusterId, Command, Entry, EventNumber, FileKind, InstanceId, NodeId, Object, Outcome,
    RequestId, Timestamp, UploadId, VideoFormat, VideoId,
};

const SNAPSHOT_EVERY: u64 = 20;
const PATIENCE: Option<Duration> = Some(Duration::from_secs(10));

struct Node {
    instance_id: InstanceId,
    raft: Raft<TypeConfig, StateMachine>,
    state_machine: StateMachine,
}

impl Node {
    async fn start(folder: &Path) -> Self {
        let RaftStorage {
            instance_id,
            log,
            state_machine,
        } = RaftStorage::open(Env::real(), folder.to_owned())
            .await
            .unwrap();
        let config = Config {
            snapshot_policy: SnapshotPolicy::LogsSinceLast(SNAPSHOT_EVERY),
            max_in_snapshot_log_to_keep: 5,
            ..Config::default()
        };
        let config = Arc::new(config.validate().unwrap());
        let raft = Raft::new(instance_id, config, NoPeers, log, state_machine.clone());
        Self {
            instance_id,
            raft: AsyncRuntimeOf::<TypeConfig>::scope(1, raft).await.unwrap(),
            state_machine,
        }
    }

    async fn lead(&self) {
        let elected = self.raft.wait(PATIENCE);
        elected
            .current_leader(self.instance_id, "a leader")
            .await
            .unwrap();
    }

    async fn write(&self, request: u8, command: Command) -> Option<Outcome> {
        let entry = Entry {
            request_id: RequestId::from_bytes([request; 16]),
            proposed_at: Timestamp::from_millis(1),
            command,
        };
        self.raft.client_write(entry).await.unwrap().data
    }

    async fn open_upload(&self, request: u8, upload: u8) -> Option<Outcome> {
        let open = Command::OpenUpload {
            upload_id: UploadId::from_bytes([upload; 16]),
            deadline: Timestamp::from_millis(2),
        };
        self.write(request, open).await
    }

    async fn first_mark(&self, request: u8, cluster: ClusterId) {
        let mark = Command::MarkPublished {
            cluster,
            through: EventNumber::default(),
        };
        let marked = self.write(request, mark).await;
        assert_eq!(marked, Some(Outcome::EventsMarked));
    }

    fn state(&self) -> State {
        self.state_machine.read(State::clone)
    }
}

#[tokio::test]
async fn a_restart_goes_on_from_the_last_snapshot_and_the_log_after_it() {
    let folder = tempfile::tempdir().unwrap();
    let node = Node::start(folder.path()).await;
    let member = Member {
        node_id: NodeId::new(1),
        address: "node-1:7000".into(),
    };
    let group = BTreeMap::from([(node.instance_id, member)]);
    node.raft.initialize(group).await.unwrap();
    node.lead().await;

    let first_answer = node.open_upload(0, 0).await;
    let cluster = ClusterId::from_bytes([1; 16]);
    node.first_mark(100, cluster).await;
    let commit = Command::CommitVideo {
        upload_id: UploadId::from_bytes([0; 16]),
        video_id: VideoId::from_bytes([0; 16]),
        title: "Talk".into(),
        name: "talk.mp4".into(),
        media_type: "video/mp4".into(),
        kind: FileKind::Video(VideoFormat::Mp4),
        object: Object::new(1, 1, vec![ChunkId::of(b"talk")]).unwrap(),
        first_job: None,
        owner: None,
    };
    node.write(101, commit).await;
    for number in 1..50 {
        node.open_upload(number, number).await;
    }
    let purged = node.raft.wait(PATIENCE);
    purged
        .metrics(
            |now| now.purged.is_some_and(|last| last.index() > SNAPSHOT_EVERY),
            "a second snapshot has replaced the start of the log",
        )
        .await
        .unwrap();
    let (instance_id, state) = (node.instance_id, node.state());
    node.raft.shutdown().await.unwrap();
    drop(node);

    let node = Node::start(folder.path()).await;
    assert_eq!(node.instance_id, instance_id);
    assert_eq!(node.state(), state);
    node.lead().await;
    assert_eq!(node.open_upload(0, 99).await, first_answer);
    node.first_mark(102, ClusterId::from_bytes([2; 16])).await;
    let state = node.state();
    assert_eq!(state.outbox().cluster(), Some(cluster));
    assert_eq!(state.outbox().events().count(), 1);
    node.raft.shutdown().await.unwrap();
}

struct NoPeers;

enum Peer {}

impl RaftNetworkFactory<TypeConfig> for NoPeers {
    type Network = Peer;

    async fn new_client(&mut self, _: InstanceId, _: &Member) -> Peer {
        unreachable!("a group of one has nobody to call")
    }
}

impl RaftNetworkV2<TypeConfig> for Peer {
    type SnapshotData = Bytes;

    async fn append_entries(
        &mut self,
        _: AppendEntriesRequest<TypeConfig>,
        _: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        match *self {}
    }

    async fn vote(
        &mut self,
        _: VoteRequest<TypeConfig>,
        _: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        match *self {}
    }

    async fn full_snapshot(
        &mut self,
        _: VoteOf<TypeConfig>,
        _: SnapshotOf<TypeConfig, Bytes>,
        _: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        match *self {}
    }
}
