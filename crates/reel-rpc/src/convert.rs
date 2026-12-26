mod jobs;
mod processing;
mod workers;

use bytes::Bytes;
use reel_types::{
    Change, CheckIn, CheckInAnswer, ChunkId, ClusterMap, CommandSet, Counters, Epoch,
    FailureDomain, InstanceId, LeaseToken, LogPosition, Missing, News, Node, NodeId, NodeState,
    Object, Outcome, RequestId, Timestamp, Upload, UploadId, Video, VideoId, WorkerId,
    api::{CheckInStatus, ClusterStatus, Health, NodeStatus, WorkerStatus},
};

use crate::{
    Identity, Malformed,
    proto::{self, check_in_reply, propose_reply, propose_request},
};

pub(crate) fn bytes(id: &[u8]) -> Bytes {
    Bytes::copy_from_slice(id)
}

fn array<const N: usize>(id: &Bytes) -> Result<[u8; N], Malformed> {
    id.as_ref().try_into().map_err(|_| Malformed::Id {
        expected: N,
        actual: id.len(),
    })
}

pub(crate) fn chunk_id(id: &Bytes) -> Result<ChunkId, Malformed> {
    array(id).map(ChunkId::from_bytes)
}

pub(crate) fn request_id(id: &Bytes) -> Result<RequestId, Malformed> {
    array(id).map(RequestId::from_bytes)
}

pub(crate) fn upload_id(id: &Bytes) -> Result<UploadId, Malformed> {
    array(id).map(UploadId::from_bytes)
}

pub(crate) fn video_id(id: &Bytes) -> Result<VideoId, Malformed> {
    array(id).map(VideoId::from_bytes)
}

pub(crate) fn worker_id(id: &Bytes) -> Result<WorkerId, Malformed> {
    array(id).map(WorkerId::from_bytes)
}

pub(crate) fn instance_id(id: &Bytes) -> Result<InstanceId, Malformed> {
    array(id).map(InstanceId::from_bytes)
}

impl From<Identity> for proto::Identity {
    fn from(identity: Identity) -> Self {
        Self {
            node_id: identity.node_id.get(),
            instance_id: bytes(identity.instance_id.as_bytes()),
            in_group: identity.in_group,
            time: identity.time.as_millis(),
        }
    }
}

impl TryFrom<proto::Identity> for Identity {
    type Error = Malformed;

    fn try_from(identity: proto::Identity) -> Result<Self, Malformed> {
        Ok(Self {
            node_id: NodeId::new(identity.node_id),
            instance_id: instance_id(&identity.instance_id)?,
            in_group: identity.in_group,
            time: Timestamp::from_millis(identity.time),
        })
    }
}

fn node_to_proto(id: NodeId, node: Node) -> proto::Node {
    let state = match node.state {
        NodeState::Up => proto::NodeState::Up,
        NodeState::Down => proto::NodeState::Down,
    };
    proto::Node {
        id: id.get(),
        instance_id: bytes(node.instance_id.as_bytes()),
        address: node.address,
        capacity: node.capacity,
        failure_domain: node.failure_domain.as_str().into(),
        state: state.into(),
        commands: node.commands.get(),
    }
}

fn node_from_proto(node: proto::Node) -> Result<(NodeId, Node), Malformed> {
    let id = NodeId::new(node.id);
    let state = match node.state() {
        proto::NodeState::Up => NodeState::Up,
        proto::NodeState::Down => NodeState::Down,
        proto::NodeState::Unspecified => return Err(Malformed::Missing("state")),
    };
    let node = Node {
        instance_id: instance_id(&node.instance_id)?,
        address: node.address,
        capacity: node.capacity,
        failure_domain: FailureDomain::new(node.failure_domain),
        state,
        commands: CommandSet::new(node.commands),
    };
    Ok((id, node))
}

impl From<ClusterMap> for proto::ClusterMap {
    fn from(map: ClusterMap) -> Self {
        let nodes = map.nodes.into_iter();
        Self {
            epoch: map.epoch.get(),
            nodes: nodes.map(|(id, node)| node_to_proto(id, node)).collect(),
        }
    }
}

impl TryFrom<proto::ClusterMap> for ClusterMap {
    type Error = Malformed;

    fn try_from(map: proto::ClusterMap) -> Result<Self, Malformed> {
        let nodes = map.nodes.into_iter();
        Ok(Self {
            epoch: Epoch::new(map.epoch),
            nodes: nodes.map(node_from_proto).collect::<Result<_, _>>()?,
        })
    }
}

impl From<CheckIn> for proto::CheckInRequest {
    fn from(check_in: CheckIn) -> Self {
        let Counters {
            chunks,
            bytes,
            reads,
            missing,
        } = check_in.counters;
        Self {
            node: Some(node_to_proto(check_in.node_id, check_in.node)),
            epoch: check_in.epoch.get(),
            time: check_in.time.as_millis(),
            counters: Some(proto::Counters {
                chunks,
                bytes,
                reads,
                missing: missing.map(Into::into),
            }),
        }
    }
}

impl TryFrom<proto::CheckInRequest> for CheckIn {
    type Error = Malformed;

    fn try_from(check_in: proto::CheckInRequest) -> Result<Self, Malformed> {
        let (node_id, node) = node_from_proto(check_in.node.ok_or(Malformed::Missing("node"))?)?;
        let counters = check_in.counters.ok_or(Malformed::Missing("counters"))?;
        Ok(Self {
            node_id,
            node,
            epoch: Epoch::new(check_in.epoch),
            time: Timestamp::from_millis(check_in.time),
            counters: Counters {
                chunks: counters.chunks,
                bytes: counters.bytes,
                reads: counters.reads,
                missing: counters.missing.map(Into::into),
            },
        })
    }
}

impl From<Missing> for proto::Missing {
    fn from(missing: Missing) -> Self {
        let Missing { copies, lost } = missing;
        Self { copies, lost }
    }
}

impl From<proto::Missing> for Missing {
    fn from(missing: proto::Missing) -> Self {
        let proto::Missing { copies, lost } = missing;
        Self { copies, lost }
    }
}

impl From<CheckInAnswer> for check_in_reply::Answer {
    fn from(answer: CheckInAnswer) -> Self {
        match answer {
            CheckInAnswer::Accepted(news) => Self::News(news.into()),
            CheckInAnswer::NumberTaken(instance) => Self::NumberTaken(bytes(instance.as_bytes())),
        }
    }
}

impl TryFrom<check_in_reply::Answer> for CheckInAnswer {
    type Error = Malformed;

    fn try_from(answer: check_in_reply::Answer) -> Result<Self, Malformed> {
        Ok(match answer {
            check_in_reply::Answer::News(news) => Self::Accepted(news.try_into()?),
            check_in_reply::Answer::NumberTaken(instance) => {
                Self::NumberTaken(instance_id(&instance)?)
            }
        })
    }
}

impl From<News> for proto::News {
    fn from(news: News) -> Self {
        Self {
            newer_map: news.newer_map.map(Into::into),
            suspects: news.suspects.into_iter().map(NodeId::get).collect(),
            last_video_change: news.last_video_change.get(),
        }
    }
}

impl TryFrom<proto::News> for News {
    type Error = Malformed;

    fn try_from(news: proto::News) -> Result<Self, Malformed> {
        Ok(Self {
            newer_map: news.newer_map.map(ClusterMap::try_from).transpose()?,
            suspects: news.suspects.into_iter().map(NodeId::new).collect(),
            last_video_change: LogPosition::new(news.last_video_change),
        })
    }
}

impl From<ClusterStatus> for proto::ClusterStatus {
    fn from(status: ClusterStatus) -> Self {
        Self {
            epoch: status.epoch.get(),
            leader: status.leader.map(NodeId::get),
            nodes: status.nodes.into_iter().map(Into::into).collect(),
            workers: status.workers.into_iter().map(Into::into).collect(),
        }
    }
}

impl TryFrom<proto::ClusterStatus> for ClusterStatus {
    type Error = Malformed;

    fn try_from(status: proto::ClusterStatus) -> Result<Self, Malformed> {
        let nodes = status.nodes.into_iter().map(NodeStatus::try_from);
        let workers = status.workers.into_iter().map(WorkerStatus::try_from);
        Ok(Self {
            workers: workers.collect::<Result<_, _>>()?,
            ..Self::new(
                Epoch::new(status.epoch),
                status.leader.map(NodeId::new),
                nodes.collect::<Result<_, _>>()?,
            )
        })
    }
}

impl From<Health> for proto::Health {
    fn from(health: Health) -> Self {
        match health {
            Health::Responding => Self::Responding,
            Health::NotResponding => Self::NotResponding,
            Health::Unknown => Self::Unknown,
            Health::Down => Self::Down,
        }
    }
}

impl TryFrom<proto::Health> for Health {
    type Error = Malformed;

    fn try_from(health: proto::Health) -> Result<Self, Malformed> {
        Ok(match health {
            proto::Health::Responding => Self::Responding,
            proto::Health::NotResponding => Self::NotResponding,
            proto::Health::Unknown => Self::Unknown,
            proto::Health::Down => Self::Down,
            proto::Health::Unspecified => return Err(Malformed::Missing("health")),
        })
    }
}

impl From<NodeStatus> for proto::NodeStatus {
    fn from(node: NodeStatus) -> Self {
        Self {
            id: node.id.get(),
            address: node.address,
            health: proto::Health::from(node.health).into(),
            last_check_in: node.last_check_in.map(|last| proto::CheckInStatus {
                millis_ago: last.millis_ago,
                chunks: last.chunks,
                bytes: last.bytes,
                recent_reads: last.recent_reads,
                clock_ahead_millis: last.clock_ahead_millis,
                missing: last.missing.map(Into::into),
            }),
        }
    }
}

impl TryFrom<proto::NodeStatus> for NodeStatus {
    type Error = Malformed;

    fn try_from(node: proto::NodeStatus) -> Result<Self, Malformed> {
        Ok(Self {
            id: NodeId::new(node.id),
            health: node.health().try_into()?,
            address: node.address,
            last_check_in: node.last_check_in.map(|last| CheckInStatus {
                millis_ago: last.millis_ago,
                chunks: last.chunks,
                bytes: last.bytes,
                recent_reads: last.recent_reads,
                clock_ahead_millis: last.clock_ahead_millis,
                missing: last.missing.map(Into::into),
            }),
        })
    }
}

impl From<&Object> for proto::Object {
    fn from(object: &Object) -> Self {
        Self {
            size: object.size(),
            chunk_size: object.chunk_size(),
            chunks: object
                .chunks()
                .iter()
                .map(|id| bytes(id.as_bytes()))
                .collect(),
        }
    }
}

impl TryFrom<proto::Object> for Object {
    type Error = Malformed;

    fn try_from(object: proto::Object) -> Result<Self, Malformed> {
        let chunks = object
            .chunks
            .iter()
            .map(chunk_id)
            .collect::<Result<_, _>>()?;
        Ok(Self::new(object.size, object.chunk_size, chunks)?)
    }
}

impl From<&Video> for proto::Video {
    fn from(video: &Video) -> Self {
        Self {
            id: bytes(video.id.as_bytes()),
            title: video.title.clone(),
            media_type: video.media_type.clone(),
            created_at: video.created_at.as_millis(),
            original: Some((&video.original).into()),
        }
    }
}

impl TryFrom<proto::Video> for Video {
    type Error = Malformed;

    fn try_from(video: proto::Video) -> Result<Self, Malformed> {
        let original = video.original.ok_or(Malformed::Missing("original"))?;
        Ok(Self {
            id: video_id(&video.id)?,
            title: video.title,
            media_type: video.media_type,
            created_at: Timestamp::from_millis(video.created_at),
            original: original.try_into()?,
        })
    }
}

impl From<Upload> for proto::Upload {
    fn from(upload: Upload) -> Self {
        Self {
            id: bytes(upload.id.as_bytes()),
            deadline: upload.deadline.as_millis(),
        }
    }
}

impl TryFrom<proto::Upload> for Upload {
    type Error = Malformed;

    fn try_from(upload: proto::Upload) -> Result<Self, Malformed> {
        Ok(Self {
            id: upload_id(&upload.id)?,
            deadline: Timestamp::from_millis(upload.deadline),
        })
    }
}

impl From<Change> for propose_request::Change {
    fn from(change: Change) -> Self {
        match change {
            Change::OpenUpload => Self::OpenUpload(proto::OpenUpload {}),
            Change::CommitVideo {
                upload_id,
                title,
                media_type,
                object,
            } => Self::CommitVideo(proto::CommitVideo {
                upload_id: bytes(upload_id.as_bytes()),
                title,
                media_type,
                object: Some((&object).into()),
            }),
            Change::DeleteVideo { video_id } => Self::DeleteVideo(proto::DeleteVideo {
                id: bytes(video_id.as_bytes()),
            }),
            Change::StartProcessing { video_id } => Self::StartProcessing(proto::StartProcessing {
                video_id: bytes(video_id.as_bytes()),
            }),
        }
    }
}

impl TryFrom<propose_request::Change> for Change {
    type Error = Malformed;

    fn try_from(change: propose_request::Change) -> Result<Self, Malformed> {
        Ok(match change {
            propose_request::Change::OpenUpload(proto::OpenUpload {}) => Self::OpenUpload,
            propose_request::Change::CommitVideo(commit) => {
                let object = commit.object.ok_or(Malformed::Missing("object"))?;
                Self::CommitVideo {
                    upload_id: upload_id(&commit.upload_id)?,
                    title: commit.title,
                    media_type: commit.media_type,
                    object: object.try_into()?,
                }
            }
            propose_request::Change::DeleteVideo(delete) => Self::DeleteVideo {
                video_id: video_id(&delete.id)?,
            },
            propose_request::Change::StartProcessing(start) => Self::StartProcessing {
                video_id: video_id(&start.video_id)?,
            },
        })
    }
}

impl From<Outcome> for propose_reply::Outcome {
    fn from(outcome: Outcome) -> Self {
        match outcome {
            Outcome::UploadOpened(upload) => Self::UploadOpened(upload.into()),
            Outcome::VideoCommitted(id) => Self::VideoCommitted(bytes(id.as_bytes())),
            Outcome::NoSuchUpload => Self::NoSuchUpload(proto::NoSuchUpload {}),
            Outcome::VideoDeleted(id) => Self::VideoDeleted(bytes(id.as_bytes())),
            Outcome::NoSuchVideo => Self::NoSuchVideo(proto::NoSuchVideo {}),
            Outcome::ClusterMapUpdated(epoch) => Self::ClusterMapUpdated(epoch.get()),
            Outcome::WrongEpoch(epoch) => Self::WrongEpoch(epoch.get()),
            Outcome::ProcessingStarted => Self::ProcessingStarted(proto::ProcessingStarted {}),
            Outcome::JobsRenewed => Self::JobsRenewed(proto::JobsRenewed {}),
            Outcome::LeaseGranted(token) => Self::LeaseGranted(token.get()),
            Outcome::LeaseRefused => Self::LeaseRefused(proto::LeaseRefused {}),
            Outcome::JobCompleted => Self::JobCompleted(proto::JobCompleted {}),
            Outcome::JobRequeued => Self::JobRequeued(proto::JobRequeued {}),
            Outcome::JobFailed => Self::JobFailed(proto::JobFailed {}),
            Outcome::LeaseOver => Self::LeaseOver(proto::LeaseOver {}),
            Outcome::OutputRefused => Self::OutputRefused(proto::OutputRefused {}),
        }
    }
}

impl TryFrom<propose_reply::Outcome> for Outcome {
    type Error = Malformed;

    fn try_from(outcome: propose_reply::Outcome) -> Result<Self, Malformed> {
        Ok(match outcome {
            propose_reply::Outcome::UploadOpened(upload) => Self::UploadOpened(upload.try_into()?),
            propose_reply::Outcome::VideoCommitted(id) => Self::VideoCommitted(video_id(&id)?),
            propose_reply::Outcome::NoSuchUpload(proto::NoSuchUpload {}) => Self::NoSuchUpload,
            propose_reply::Outcome::VideoDeleted(id) => Self::VideoDeleted(video_id(&id)?),
            propose_reply::Outcome::NoSuchVideo(proto::NoSuchVideo {}) => Self::NoSuchVideo,
            propose_reply::Outcome::ClusterMapUpdated(epoch) => {
                Self::ClusterMapUpdated(Epoch::new(epoch))
            }
            propose_reply::Outcome::WrongEpoch(epoch) => Self::WrongEpoch(Epoch::new(epoch)),
            propose_reply::Outcome::ProcessingStarted(proto::ProcessingStarted {}) => {
                Self::ProcessingStarted
            }
            propose_reply::Outcome::JobsRenewed(proto::JobsRenewed {}) => Self::JobsRenewed,
            propose_reply::Outcome::LeaseGranted(token) => {
                Self::LeaseGranted(LeaseToken::new(token))
            }
            propose_reply::Outcome::LeaseRefused(proto::LeaseRefused {}) => Self::LeaseRefused,
            propose_reply::Outcome::JobCompleted(proto::JobCompleted {}) => Self::JobCompleted,
            propose_reply::Outcome::JobRequeued(proto::JobRequeued {}) => Self::JobRequeued,
            propose_reply::Outcome::JobFailed(proto::JobFailed {}) => Self::JobFailed,
            propose_reply::Outcome::LeaseOver(proto::LeaseOver {}) => Self::LeaseOver,
            propose_reply::Outcome::OutputRefused(proto::OutputRefused {}) => Self::OutputRefused,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_outcome_survives_the_trip() {
        let video = VideoId::from_bytes([1; 16]);
        let upload = Upload {
            id: UploadId::from_bytes([2; 16]),
            deadline: Timestamp::from_millis(3),
        };
        for outcome in [
            Outcome::UploadOpened(upload),
            Outcome::VideoCommitted(video),
            Outcome::NoSuchUpload,
            Outcome::VideoDeleted(video),
            Outcome::NoSuchVideo,
            Outcome::ClusterMapUpdated(Epoch::new(4)),
            Outcome::WrongEpoch(Epoch::new(5)),
            Outcome::ProcessingStarted,
            Outcome::JobsRenewed,
            Outcome::LeaseGranted(LeaseToken::new(6)),
            Outcome::LeaseRefused,
            Outcome::JobCompleted,
            Outcome::JobRequeued,
            Outcome::JobFailed,
            Outcome::LeaseOver,
            Outcome::OutputRefused,
        ] {
            let sent = propose_reply::Outcome::from(outcome.clone());
            assert_eq!(Outcome::try_from(sent).unwrap(), outcome);
        }
    }

    #[test]
    fn a_check_in_and_its_answers_survive_the_trip() {
        let node = Node {
            instance_id: InstanceId::from_bytes([1; 16]),
            address: "reeld-2:7000".into(),
            capacity: u64::MAX,
            failure_domain: FailureDomain::new("rack-1"),
            state: NodeState::Up,
            commands: CommandSet::new(11),
        };
        let lost = Node {
            state: NodeState::Down,
            ..node.clone()
        };
        let map = ClusterMap {
            epoch: Epoch::new(3),
            nodes: [(NodeId::new(2), node.clone()), (NodeId::new(5), lost)].into(),
        };
        let news = News {
            newer_map: Some(map),
            suspects: [NodeId::new(3), NodeId::new(4)].into(),
            last_video_change: LogPosition::new(10),
        };
        let check_in = CheckIn {
            node_id: NodeId::new(2),
            node,
            epoch: Epoch::new(4),
            time: Timestamp::from_millis(5),
            counters: Counters {
                chunks: 6,
                bytes: 7,
                reads: 8,
                missing: Some(Missing {
                    copies: 9,
                    lost: 10,
                }),
            },
        };
        let mut knows_less = check_in.clone();
        knows_less.counters.missing = None;
        for check_in in [check_in, knows_less] {
            let sent = proto::CheckInRequest::from(check_in.clone());
            assert_eq!(CheckIn::try_from(sent).unwrap(), check_in);
        }
        for answer in [
            CheckInAnswer::Accepted(News::default()),
            CheckInAnswer::Accepted(news),
            CheckInAnswer::NumberTaken(InstanceId::from_bytes([9; 16])),
        ] {
            let sent = check_in_reply::Answer::from(answer.clone());
            assert_eq!(CheckInAnswer::try_from(sent).unwrap(), answer);
        }
    }

    #[test]
    fn a_cluster_status_survives_the_trip() {
        let node = |id, health, last_check_in| NodeStatus {
            id: NodeId::new(id),
            address: format!("reeld-{id}:7000"),
            health,
            last_check_in,
        };
        let last = CheckInStatus {
            millis_ago: 1,
            chunks: 2,
            bytes: 3,
            recent_reads: 4,
            clock_ahead_millis: -5,
            missing: Some(Missing { copies: 6, lost: 7 }),
        };
        let knows_less = CheckInStatus {
            missing: None,
            ..last
        };
        let status = ClusterStatus::new(
            Epoch::new(6),
            Some(NodeId::new(1)),
            vec![
                node(1, Health::Responding, Some(last)),
                node(2, Health::NotResponding, Some(knows_less)),
                node(3, Health::Unknown, None),
                node(4, Health::Down, None),
            ],
        );
        for status in [status, ClusterStatus::default()] {
            let sent = proto::ClusterStatus::from(status.clone());
            assert_eq!(ClusterStatus::try_from(sent).unwrap(), status);
        }
        let nothing = proto::NodeStatus::default();
        assert_eq!(
            NodeStatus::try_from(nothing),
            Err(Malformed::Missing("health"))
        );
    }
}
