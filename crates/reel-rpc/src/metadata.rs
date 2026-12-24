use std::sync::Arc;

use futures_util::{
    StreamExt,
    stream::{self, BoxStream},
};
use reel_env::Env;
use reel_types::{
    Change, CheckIn, CheckInAnswer, Metadata, Outcome, Reply, RequestId, Upload, UploadId, Video,
    VideoId, api::ClusterStatus,
};
use tonic::{Request, Response, Status};

use crate::{
    InvalidAddress, Malformed, RpcError,
    convert::{bytes, request_id, upload_id, video_id},
    link::Link,
    proto::{
        self, CheckInReply, CheckInRequest, ClusterStatusRequest, GetUploadReply, GetUploadRequest,
        GetVideoReply, GetVideoRequest, ListVideosRequest, ProposeReply, ProposeRequest,
        metadata_client::MetadataClient, metadata_server,
    },
    server::failure,
};

/// Answers the check-ins of other nodes, and says what they have told it. Only the leader of the
/// metadata group can.
pub trait CheckIns: Send + Sync {
    fn check_in(&self, check_in: CheckIn) -> Reply<'_, CheckInAnswer>;

    fn status(&self) -> Reply<'_, ClusterStatus>;
}

/// The metadata of one other node.
pub struct RemoteMetadata {
    link: Link,
}

impl RemoteMetadata {
    /// Call this on a Tokio runtime. It connects once there is something to ask.
    pub fn new(env: Env, address: &str) -> Result<Self, InvalidAddress> {
        Ok(Self {
            link: Link::new(env, address)?,
        })
    }

    async fn propose(&self, id: RequestId, change: Change) -> Result<Outcome, RpcError> {
        let request = ProposeRequest {
            request_id: bytes(id.as_bytes()),
            change: Some(change.into()),
        };
        self.link
            .call(request, |channel, request| async move {
                let reply = MetadataClient::new(channel).propose(request).await?;
                let outcome = reply.into_inner().outcome;
                Ok(outcome.ok_or(Malformed::Missing("outcome"))?.try_into()?)
            })
            .await
    }

    async fn video(&self, id: VideoId) -> Result<Option<Arc<Video>>, RpcError> {
        let id = bytes(id.as_bytes());
        self.link
            .call(GetVideoRequest { id }, |channel, request| async move {
                let reply = MetadataClient::new(channel).get_video(request).await?;
                let video = reply.into_inner().video.map(Video::try_from);
                Ok(video.transpose()?.map(Arc::new))
            })
            .await
    }

    async fn videos(&self) -> Result<Vec<Arc<Video>>, RpcError> {
        self.link
            .call(ListVideosRequest {}, |channel, request| async move {
                let reply = MetadataClient::new(channel).list_videos(request).await?;
                let mut list = reply.into_inner();
                let mut videos = Vec::new();
                while let Some(video) = list.message().await? {
                    videos.push(Arc::new(video.try_into()?));
                }
                Ok(videos)
            })
            .await
    }

    async fn upload(&self, id: UploadId) -> Result<Option<Upload>, RpcError> {
        let id = bytes(id.as_bytes());
        self.link
            .call(GetUploadRequest { id }, |channel, request| async move {
                let reply = MetadataClient::new(channel).get_upload(request).await?;
                let upload = reply.into_inner().upload.map(Upload::try_from);
                Ok(upload.transpose()?)
            })
            .await
    }

    async fn check_in(&self, check_in: CheckIn) -> Result<CheckInAnswer, RpcError> {
        let request = CheckInRequest::from(check_in);
        self.link
            .call(request, |channel, request| async move {
                let reply = MetadataClient::new(channel).check_in(request).await?;
                let answer = reply.into_inner().answer;
                Ok(answer.ok_or(Malformed::Missing("answer"))?.try_into()?)
            })
            .await
    }

    async fn status(&self) -> Result<ClusterStatus, RpcError> {
        self.link
            .call(ClusterStatusRequest {}, |channel, request| async move {
                let mut client = MetadataClient::new(channel);
                let reply = client.get_cluster_status(request).await?;
                Ok(reply.into_inner().try_into()?)
            })
            .await
    }
}

impl Metadata for RemoteMetadata {
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome> {
        Box::pin(async move { Ok(self.propose(request_id, change).await?) })
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        Box::pin(async move { Ok(self.video(id).await?) })
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        Box::pin(async move { Ok(self.videos().await?) })
    }

    fn upload(&self, id: UploadId) -> Reply<'_, Option<Upload>> {
        Box::pin(async move { Ok(self.upload(id).await?) })
    }
}

impl CheckIns for RemoteMetadata {
    fn check_in(&self, check_in: CheckIn) -> Reply<'_, CheckInAnswer> {
        Box::pin(async move { Ok(self.check_in(check_in).await?) })
    }

    fn status(&self) -> Reply<'_, ClusterStatus> {
        Box::pin(async move { Ok(self.status().await?) })
    }
}

pub(crate) struct MetadataService {
    pub(crate) metadata: Arc<dyn Metadata>,
    pub(crate) check_ins: Arc<dyn CheckIns>,
}

#[tonic::async_trait]
impl metadata_server::Metadata for MetadataService {
    type ListVideosStream = BoxStream<'static, Result<proto::Video, Status>>;

    async fn propose(
        &self,
        request: Request<ProposeRequest>,
    ) -> Result<Response<ProposeReply>, Status> {
        let request = request.into_inner();
        let id = request_id(&request.request_id)?;
        let change = request.change.ok_or(Malformed::Missing("change"))?;
        let outcome = self.metadata.propose(id, change.try_into()?).await;
        Ok(Response::new(ProposeReply {
            outcome: Some(outcome.map_err(|error| failure(&error))?.into()),
        }))
    }

    async fn get_video(
        &self,
        request: Request<GetVideoRequest>,
    ) -> Result<Response<GetVideoReply>, Status> {
        let id = video_id(&request.into_inner().id)?;
        let video = self
            .metadata
            .video(id)
            .await
            .map_err(|error| failure(&error))?;
        Ok(Response::new(GetVideoReply {
            video: video.map(|video| (&*video).into()),
        }))
    }

    async fn list_videos(
        &self,
        _: Request<ListVideosRequest>,
    ) -> Result<Response<Self::ListVideosStream>, Status> {
        let videos = self
            .metadata
            .videos()
            .await
            .map_err(|error| failure(&error))?;
        let videos = videos.into_iter().map(|video| Ok((&*video).into()));
        Ok(Response::new(stream::iter(videos).boxed()))
    }

    async fn get_upload(
        &self,
        request: Request<GetUploadRequest>,
    ) -> Result<Response<GetUploadReply>, Status> {
        let id = upload_id(&request.into_inner().id)?;
        let upload = self
            .metadata
            .upload(id)
            .await
            .map_err(|error| failure(&error))?;
        Ok(Response::new(GetUploadReply {
            upload: upload.map(Into::into),
        }))
    }

    async fn check_in(
        &self,
        request: Request<CheckInRequest>,
    ) -> Result<Response<CheckInReply>, Status> {
        let check_in = request.into_inner().try_into()?;
        let answer = self.check_ins.check_in(check_in).await;
        Ok(Response::new(CheckInReply {
            answer: Some(answer.map_err(|error| failure(&error))?.into()),
        }))
    }

    async fn get_cluster_status(
        &self,
        _: Request<ClusterStatusRequest>,
    ) -> Result<Response<proto::ClusterStatus>, Status> {
        let status = self.check_ins.status().await;
        let status = status.map_err(|error| failure(&error))?;
        Ok(Response::new(status.into()))
    }
}
