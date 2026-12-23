use std::sync::Arc;

use futures_util::{
    StreamExt,
    stream::{self, BoxStream},
};
use reel_env::Env;
use reel_types::{Change, Metadata, Outcome, Reply, RequestId, Upload, UploadId, Video, VideoId};
use tonic::{Request, Response, Status};

use crate::{
    InvalidAddress, Malformed, RpcError,
    convert::{bytes, request_id, upload_id, video_id},
    link::Link,
    proto::{
        self, GetUploadReply, GetUploadRequest, GetVideoReply, GetVideoRequest, ListVideosRequest,
        ProposeReply, ProposeRequest, metadata_client::MetadataClient, metadata_server,
    },
    server::internal,
};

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

pub(crate) struct MetadataService(pub(crate) Arc<dyn Metadata>);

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
        let outcome = self.0.propose(id, change.try_into()?).await;
        Ok(Response::new(ProposeReply {
            outcome: Some(outcome.map_err(|error| internal(&error))?.into()),
        }))
    }

    async fn get_video(
        &self,
        request: Request<GetVideoRequest>,
    ) -> Result<Response<GetVideoReply>, Status> {
        let id = video_id(&request.into_inner().id)?;
        let video = self.0.video(id).await.map_err(|error| internal(&error))?;
        Ok(Response::new(GetVideoReply {
            video: video.map(|video| (&*video).into()),
        }))
    }

    async fn list_videos(
        &self,
        _: Request<ListVideosRequest>,
    ) -> Result<Response<Self::ListVideosStream>, Status> {
        let videos = self.0.videos().await.map_err(|error| internal(&error))?;
        let videos = videos.into_iter().map(|video| Ok((&*video).into()));
        Ok(Response::new(stream::iter(videos).boxed()))
    }

    async fn get_upload(
        &self,
        request: Request<GetUploadRequest>,
    ) -> Result<Response<GetUploadReply>, Status> {
        let id = upload_id(&request.into_inner().id)?;
        let upload = self.0.upload(id).await.map_err(|error| internal(&error))?;
        Ok(Response::new(GetUploadReply {
            upload: upload.map(Into::into),
        }))
    }
}
