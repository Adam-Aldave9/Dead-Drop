mod jobs;
mod kind;
mod processing;
mod workers;

use bytes::Bytes;
use video_types::{
    Change, CheckIn, CheckInAnswer, ChunkId, ClusterMap, CommandSet, Counters, Epoch,
    FailureDomain, Heat, HotList, InstanceId, LeaseToken, LogPosition, Missing, News, Node, NodeId,
    NodeState, Object, Outcome, OwnerHash, RequestId, TimeWindow, Timestamp, Upload, UploadId,
    Video, VideoId, WorkerId,
    api::{CheckInStatus, ClusterStatus, Health, NodeStatus, OutboxStatus, WorkerStatus},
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

fn owner_hash(hash: &Bytes) -> Result<OwnerHash, Malformed> {
    array(hash).map(OwnerHash::from_bytes)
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
            missing_extra,
        } = check_in.counters;
        let hot_videos = missing_extra.into_iter();
        Self {
            node: Some(node_to_proto(check_in.node_id, check_in.node)),
            epoch: check_in.epoch.get(),
            time: check_in.time.as_millis(),
            counters: Some(proto::Counters {
                chunks,
                bytes,
                reads,
                missing: missing.map(Into::into),
                hot_videos: hot_videos
                    .map(|(id, missing)| hot_video_to_proto(id, Some(missing)))
                    .collect(),
            }),
        }
    }
}

impl TryFrom<proto::CheckInRequest> for CheckIn {
    type Error = Malformed;

    fn try_from(check_in: proto::CheckInRequest) -> Result<Self, Malformed> {
        let (node_id, node) = node_from_proto(check_in.node.ok_or(Malformed::Missing("node"))?)?;
        let counters = check_in.counters.ok_or(Malformed::Missing("counters"))?;
        let hot_videos = counters.hot_videos.iter().map(|video| {
            let missing = video.missing.ok_or(Malformed::Missing("missing"))?;
            Ok((video_id(&video.id)?, missing))
        });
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
                missing_extra: hot_videos.collect::<Result<_, Malformed>>()?,
            },
        })
    }
}

fn hot_video_to_proto(id: VideoId, missing: Option<u64>) -> proto::HotVideo {
    proto::HotVideo {
        id: bytes(id.as_bytes()),
        missing,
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
            hot: Some(news.hot.into()),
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
            hot: news.hot.unwrap_or_default().try_into()?,
        })
    }
}

impl From<HotList> for proto::HotList {
    fn from(hot: HotList) -> Self {
        let videos = hot.videos.iter();
        Self {
            version: hot.version.get(),
            videos: videos.map(|id| bytes(id.as_bytes())).collect(),
        }
    }
}

impl TryFrom<proto::HotList> for HotList {
    type Error = Malformed;

    fn try_from(hot: proto::HotList) -> Result<Self, Malformed> {
        let videos = hot.videos.iter();
        Ok(Self {
            version: LogPosition::new(hot.version),
            videos: videos.map(video_id).collect::<Result<_, _>>()?,
        })
    }
}

impl From<ClusterStatus> for proto::ClusterStatus {
    fn from(status: ClusterStatus) -> Self {
        let hot_videos = status.hot_videos.into_iter();
        Self {
            epoch: status.epoch.get(),
            leader: status.leader.map(NodeId::get),
            nodes: status.nodes.into_iter().map(Into::into).collect(),
            workers: status.workers.into_iter().map(Into::into).collect(),
            hot_videos: hot_videos
                .map(|(id, missing)| hot_video_to_proto(id, missing))
                .collect(),
            outbox: status.outbox.map(|outbox| proto::OutboxStatus {
                waiting: outbox.waiting,
                oldest_millis_ago: outbox.oldest_millis_ago,
                dropped: outbox.dropped,
            }),
        }
    }
}

impl TryFrom<proto::ClusterStatus> for ClusterStatus {
    type Error = Malformed;

    fn try_from(status: proto::ClusterStatus) -> Result<Self, Malformed> {
        let nodes = status.nodes.into_iter().map(NodeStatus::try_from);
        let workers = status.workers.into_iter().map(WorkerStatus::try_from);
        let hot_videos = status.hot_videos.iter();
        let hot_videos = hot_videos.map(|video| Ok((video_id(&video.id)?, video.missing)));
        Ok(Self {
            hot_videos: hot_videos.collect::<Result<_, Malformed>>()?,
            workers: workers.collect::<Result<_, _>>()?,
            outbox: status.outbox.map(|outbox| OutboxStatus {
                waiting: outbox.waiting,
                oldest_millis_ago: outbox.oldest_millis_ago,
                dropped: outbox.dropped,
            }),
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
            name: video.name.clone(),
            media_type: video.media_type.clone(),
            kind: proto::FileKind::from(video.kind).into(),
            created_at: video.created_at.as_millis(),
            original: Some((&video.original).into()),
            owner: video.owner.map(|owner| bytes(owner.as_bytes())),
        }
    }
}

impl TryFrom<proto::Video> for Video {
    type Error = Malformed;

    fn try_from(video: proto::Video) -> Result<Self, Malformed> {
        let kind = video.kind().try_into()?;
        let original = video.original.ok_or(Malformed::Missing("original"))?;
        Ok(Self {
            id: video_id(&video.id)?,
            title: video.title,
            name: video.name,
            media_type: video.media_type,
            kind,
            created_at: Timestamp::from_millis(video.created_at),
            original: original.try_into()?,
            owner: video.owner.as_ref().map(owner_hash).transpose()?,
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
                name,
                media_type,
                kind,
                object,
                owner,
            } => Self::CommitVideo(proto::CommitVideo {
                upload_id: bytes(upload_id.as_bytes()),
                title,
                name,
                media_type,
                kind: proto::FileKind::from(kind).into(),
                object: Some((&object).into()),
                owner: owner.map(|owner| bytes(owner.as_bytes())),
            }),
            Change::DeleteVideo { video_id } => Self::DeleteVideo(proto::DeleteVideo {
                id: bytes(video_id.as_bytes()),
            }),
            Change::StartProcessing { video_id } => Self::StartProcessing(proto::StartProcessing {
                video_id: bytes(video_id.as_bytes()),
            }),
            Change::SetHot {
                video_id,
                heat,
                window,
            } => {
                let heat = match heat {
                    Heat::Hot => proto::Heat::Hot,
                    Heat::Cool => proto::Heat::Cool,
                };
                Self::SetHot(proto::SetHot {
                    video_id: bytes(video_id.as_bytes()),
                    heat: heat.into(),
                    window: window.get(),
                })
            }
        }
    }
}

impl TryFrom<propose_request::Change> for Change {
    type Error = Malformed;

    fn try_from(change: propose_request::Change) -> Result<Self, Malformed> {
        Ok(match change {
            propose_request::Change::OpenUpload(proto::OpenUpload {}) => Self::OpenUpload,
            propose_request::Change::CommitVideo(commit) => Self::CommitVideo {
                upload_id: upload_id(&commit.upload_id)?,
                kind: commit.kind().try_into()?,
                title: commit.title,
                name: commit.name,
                media_type: commit.media_type,
                object: commit
                    .object
                    .ok_or(Malformed::Missing("object"))?
                    .try_into()?,
                owner: commit.owner.as_ref().map(owner_hash).transpose()?,
            },
            propose_request::Change::DeleteVideo(delete) => Self::DeleteVideo {
                video_id: video_id(&delete.id)?,
            },
            propose_request::Change::StartProcessing(start) => Self::StartProcessing {
                video_id: video_id(&start.video_id)?,
            },
            propose_request::Change::SetHot(set) => Self::SetHot {
                video_id: video_id(&set.video_id)?,
                heat: match set.heat() {
                    proto::Heat::Hot => Heat::Hot,
                    proto::Heat::Cool => Heat::Cool,
                    proto::Heat::Unspecified => return Err(Malformed::Missing("heat")),
                },
                window: TimeWindow::new(set.window),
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
            Outcome::HeatSet => Self::HeatSet(proto::HeatSet {}),
            Outcome::OutdatedWindow => Self::OutdatedWindow(proto::OutdatedWindow {}),
            Outcome::HotListFull => Self::HotListFull(proto::HotListFull {}),
            Outcome::WindowAhead => Self::WindowAhead(proto::WindowAhead {}),
            Outcome::EventsMarked => Self::EventsMarked(proto::EventsMarked {}),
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
            propose_reply::Outcome::HeatSet(proto::HeatSet {}) => Self::HeatSet,
            propose_reply::Outcome::OutdatedWindow(proto::OutdatedWindow {}) => {
                Self::OutdatedWindow
            }
            propose_reply::Outcome::HotListFull(proto::HotListFull {}) => Self::HotListFull,
            propose_reply::Outcome::WindowAhead(proto::WindowAhead {}) => Self::WindowAhead,
            propose_reply::Outcome::EventsMarked(proto::EventsMarked {}) => Self::EventsMarked,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use video_types::{FileKind, VideoFormat};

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
            Outcome::HeatSet,
            Outcome::OutdatedWindow,
            Outcome::HotListFull,
            Outcome::WindowAhead,
            Outcome::EventsMarked,
        ] {
            let sent = propose_reply::Outcome::from(outcome.clone());
            assert_eq!(Outcome::try_from(sent).unwrap(), outcome);
        }
    }

    #[test]
    fn a_video_and_its_commit_survive_the_trip_with_and_without_an_owner() {
        let object = Object::new(4, 4, vec![ChunkId::of(b"data")]).unwrap();
        for owner in [None, Some(OwnerHash::from_bytes([3; 32]))] {
            let video = Video {
                id: VideoId::from_bytes([1; 16]),
                title: "Talk".into(),
                name: "talk.mp4".into(),
                media_type: "video/mp4".into(),
                kind: FileKind::Video(VideoFormat::Mp4),
                created_at: Timestamp::from_millis(5),
                original: object.clone(),
                owner,
            };
            let sent = proto::Video::from(&video);
            assert_eq!(Video::try_from(sent).unwrap(), video);

            let change = Change::CommitVideo {
                upload_id: UploadId::from_bytes([2; 16]),
                title: "Talk".into(),
                name: "talk.mp4".into(),
                media_type: "video/mp4".into(),
                kind: FileKind::Video(VideoFormat::Mp4),
                object: object.clone(),
                owner,
            };
            let sent = propose_request::Change::from(change.clone());
            assert_eq!(Change::try_from(sent).unwrap(), change);
        }
    }

    #[test]
    fn hot_and_cool_survive_the_trip() {
        for heat in [Heat::Hot, Heat::Cool] {
            let change = Change::SetHot {
                video_id: VideoId::from_bytes([1; 16]),
                heat,
                window: TimeWindow::new(2),
            };
            let sent = propose_request::Change::from(change.clone());
            assert_eq!(Change::try_from(sent).unwrap(), change);
        }
        let nothing = proto::SetHot {
            video_id: bytes(&[1; 16]),
            ..proto::SetHot::default()
        };
        assert_eq!(
            Change::try_from(propose_request::Change::SetHot(nothing)),
            Err(Malformed::Missing("heat"))
        );
    }

    #[test]
    fn a_check_in_and_its_answers_survive_the_trip() {
        let node = Node {
            instance_id: InstanceId::from_bytes([1; 16]),
            address: "node-2:7000".into(),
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
            hot: HotList {
                version: LogPosition::new(9),
                videos: [11, 12].map(|byte| VideoId::from_bytes([byte; 16])).into(),
            },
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
                missing_extra: [(VideoId::from_bytes([11; 16]), 12)].into(),
            },
        };
        let mut knows_less = check_in.clone();
        knows_less.counters.missing = None;
        knows_less.counters.missing_extra.clear();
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
            address: format!("node-{id}:7000"),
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
        let hot_videos = [(8, Some(9)), (10, None)];
        let hot_videos =
            hot_videos.map(|(byte, missing)| (VideoId::from_bytes([byte; 16]), missing));
        let mut status = ClusterStatus::new(
            Epoch::new(6),
            Some(NodeId::new(1)),
            vec![
                node(1, Health::Responding, Some(last)),
                node(2, Health::NotResponding, Some(knows_less)),
                node(3, Health::Unknown, None),
                node(4, Health::Down, None),
            ],
        );
        status.hot_videos = hot_videos.into();
        status.outbox = Some(OutboxStatus {
            waiting: 7,
            oldest_millis_ago: Some(8),
            dropped: 9,
        });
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

    #[test]
    fn a_file_of_any_size_survives_the_trip() {
        let full = video_types::MAX_CHUNKS as u64 * 1_000;
        for size in [0, 1, 999, 1_000, 1_001, full - 1, full] {
            let count = size.div_ceil(1_000) as usize;
            let chunks = vec![ChunkId::of(b"data"); count];
            let object = Object::new(size, 1_000, chunks).unwrap();
            let sent = proto::Object::from(&object);
            assert_eq!(Object::try_from(sent).unwrap(), object);
        }
        for (size, chunks) in [(0, 1), (1, 0)] {
            let sent = proto::Object {
                size,
                chunk_size: 1_000,
                chunks: vec![bytes(&[1; 32]); chunks],
            };
            assert!(Object::try_from(sent).is_err());
        }
    }
}
