use bytes::Bytes;
use reel_types::{
    Change, ChunkId, Epoch, InstanceId, NodeId, Object, Outcome, RequestId, Timestamp, Upload,
    UploadId, Video, VideoId,
};

use crate::{
    Identity, Malformed,
    proto::{self, propose_reply, propose_request},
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

pub(crate) fn instance_id(id: &Bytes) -> Result<InstanceId, Malformed> {
    array(id).map(InstanceId::from_bytes)
}

impl From<Identity> for proto::Identity {
    fn from(identity: Identity) -> Self {
        Self {
            node_id: identity.node_id.get(),
            instance_id: bytes(identity.instance_id.as_bytes()),
            in_group: identity.in_group,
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
        ] {
            let sent = propose_reply::Outcome::from(outcome.clone());
            assert_eq!(Outcome::try_from(sent).unwrap(), outcome);
        }
    }
}
