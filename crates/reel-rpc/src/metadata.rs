use std::{iter, sync::Arc};

use bytes::Bytes;
use futures_util::{
    StreamExt,
    stream::{self, BoxStream},
};
use reel_env::Env;
use reel_types::{
    Change, CheckIn, CheckInAnswer, Epoch, LiveList, LiveLists, LogPosition, Metadata, News,
    Outcome, Processing, Reply, RequestId, Upload, UploadId, Video, VideoId, api::ClusterStatus,
};
use tonic::{Request, Response, Status};

use crate::{
    InvalidAddress, Malformed, Raft, RpcError,
    convert::{bytes, request_id, upload_id, video_id},
    link::Link,
    pieces,
    proto::{
        self, CheckInReply, CheckInRequest, ClusterStatusRequest, GetProcessingReply,
        GetProcessingRequest, GetUploadReply, GetUploadRequest, GetVideoReply, GetVideoRequest,
        ListVideosPart, ListVideosRequest, LiveListHeader, LiveListPart, LiveListRequest,
        NewsRequest, ProposeReply, ProposeRequest, Unchanged, list_videos_part, live_list_part,
        metadata_client::MetadataClient, metadata_server,
    },
    raft::MAX_MESSAGE_SIZE,
    server::failure,
};

/// Answers the check-ins of other nodes, and says what they have told it. Only the leader of the
/// metadata group can.
pub trait CheckIns: Send + Sync {
    fn check_in(&self, check_in: CheckIn) -> Reply<'_, CheckInAnswer>;

    /// For a node that never appears on the map. `epoch` is that of the newest map it has.
    fn news(&self, epoch: Epoch) -> Reply<'_, News>;

    fn status(&self) -> Reply<'_, ClusterStatus>;
}

/// What another node said, and how much of the metadata log it had applied at least.
#[derive(Debug, Clone)]
pub struct AsOf<T> {
    pub position: LogPosition,
    pub value: T,
}

/// The metadata of one other node.
pub struct RemoteMetadata {
    pub(crate) link: Link,
}

impl RemoteMetadata {
    /// Call this on a Tokio runtime. It connects once there is something to ask.
    pub fn new(env: Env, address: &str) -> Result<Self, InvalidAddress> {
        Ok(Self {
            link: Link::new(env, address)?,
        })
    }

    pub async fn propose_as_of(
        &self,
        id: RequestId,
        change: Change,
    ) -> Result<AsOf<Outcome>, RpcError> {
        let request = ProposeRequest {
            request_id: bytes(id.as_bytes()),
            change: Some(change.into()),
        };
        self.link
            .call(request, |channel, request| async move {
                let reply = MetadataClient::new(channel).propose(request).await?;
                let ProposeReply { outcome, position } = reply.into_inner();
                Ok(AsOf {
                    position: LogPosition::new(position),
                    value: outcome.ok_or(Malformed::Missing("outcome"))?.try_into()?,
                })
            })
            .await
    }

    pub async fn video_as_of(&self, id: VideoId) -> Result<AsOf<Option<Arc<Video>>>, RpcError> {
        let id = bytes(id.as_bytes());
        self.link
            .call(GetVideoRequest { id }, |channel, request| async move {
                let reply = MetadataClient::new(channel).get_video(request).await?;
                let GetVideoReply { video, position } = reply.into_inner();
                let video = video.map(Video::try_from).transpose()?;
                Ok(AsOf {
                    position: LogPosition::new(position),
                    value: video.map(Arc::new),
                })
            })
            .await
    }

    pub async fn videos_as_of(&self) -> Result<AsOf<Vec<Arc<Video>>>, RpcError> {
        self.link
            .call(ListVideosRequest {}, |channel, request| async move {
                let reply = MetadataClient::new(channel).list_videos(request).await?;
                let mut list = reply.into_inner();
                let first = list.message().await?.and_then(|part| part.part);
                let Some(list_videos_part::Part::Position(position)) = first else {
                    return Err(Malformed::Missing("position").into());
                };
                let mut videos = Vec::new();
                while let Some(ListVideosPart { part }) = list.message().await? {
                    let Some(list_videos_part::Part::Video(video)) = part else {
                        return Err(Malformed::Missing("video").into());
                    };
                    videos.push(Arc::new(video.try_into()?));
                }
                Ok(AsOf {
                    position: LogPosition::new(position),
                    value: videos,
                })
            })
            .await
    }

    pub async fn processing_as_of(
        &self,
        id: VideoId,
    ) -> Result<AsOf<Option<Arc<Processing>>>, RpcError> {
        let video_id = bytes(id.as_bytes());
        self.link
            .call(
                GetProcessingRequest { video_id },
                |channel, request| async move {
                    // Each failed job of a long video adds its reason.
                    let mut client =
                        MetadataClient::new(channel).max_decoding_message_size(MAX_MESSAGE_SIZE);
                    let reply = client.get_processing(request).await?;
                    let GetProcessingReply {
                        processing,
                        position,
                    } = reply.into_inner();
                    let processing = processing.map(Processing::try_from).transpose()?;
                    Ok(AsOf {
                        position: LogPosition::new(position),
                        value: processing.map(Arc::new),
                    })
                },
            )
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

    async fn news(&self, epoch: Epoch) -> Result<News, RpcError> {
        let epoch = epoch.get();
        self.link
            .call(NewsRequest { epoch }, |channel, request| async move {
                let reply = MetadataClient::new(channel).get_news(request).await?;
                Ok(reply.into_inner().try_into()?)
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

    async fn live_list(&self, known: Option<LogPosition>) -> Result<Option<LiveList>, RpcError> {
        let known = known.map(LogPosition::get);
        self.link
            .call(LiveListRequest { known }, |channel, request| async move {
                let reply = MetadataClient::new(channel).get_live_list(request).await?;
                let mut parts = reply.into_inner();
                let first = parts.message().await?.and_then(|part| part.part);
                let LiveListHeader { version, size } = match first {
                    Some(live_list_part::Part::Header(header)) => header,
                    Some(live_list_part::Part::Unchanged(Unchanged {})) => return Ok(None),
                    Some(live_list_part::Part::Data(_)) | None => {
                        return Err(Malformed::Missing("header").into());
                    }
                };
                let size = usize::try_from(size).map_err(|_| Malformed::LiveList)?;
                let chunks =
                    pieces::join::<_, RpcError>(&mut parts, size, |part| match part.part {
                        Some(live_list_part::Part::Data(data)) => Some(data),
                        Some(
                            live_list_part::Part::Header(_) | live_list_part::Part::Unchanged(_),
                        )
                        | None => None,
                    });
                let list = LiveList::from_bytes(LogPosition::new(version), chunks.await?);
                Ok(Some(list.ok_or(Malformed::LiveList)?))
            })
            .await
    }
}

impl Metadata for RemoteMetadata {
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome> {
        Box::pin(async move { Ok(self.propose_as_of(request_id, change).await?.value) })
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        Box::pin(async move { Ok(self.video_as_of(id).await?.value) })
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        Box::pin(async move { Ok(self.videos_as_of().await?.value) })
    }

    fn processing(&self, id: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        Box::pin(async move { Ok(self.processing_as_of(id).await?.value) })
    }

    fn upload(&self, id: UploadId) -> Reply<'_, Option<Upload>> {
        Box::pin(async move { Ok(self.upload(id).await?) })
    }
}

impl CheckIns for RemoteMetadata {
    fn check_in(&self, check_in: CheckIn) -> Reply<'_, CheckInAnswer> {
        Box::pin(async move { Ok(self.check_in(check_in).await?) })
    }

    fn news(&self, epoch: Epoch) -> Reply<'_, News> {
        Box::pin(async move { Ok(self.news(epoch).await?) })
    }

    fn status(&self) -> Reply<'_, ClusterStatus> {
        Box::pin(async move { Ok(self.status().await?) })
    }
}

impl LiveLists for RemoteMetadata {
    fn live_list(&self, known: Option<LogPosition>) -> Reply<'_, Option<LiveList>> {
        Box::pin(async move { Ok(self.live_list(known).await?) })
    }
}

pub(crate) struct MetadataService {
    pub(crate) metadata: Arc<dyn Metadata>,
    pub(crate) check_ins: Arc<dyn CheckIns>,
    pub(crate) live_lists: Arc<dyn LiveLists>,
    pub(crate) raft: Arc<dyn Raft>,
}

#[tonic::async_trait]
impl metadata_server::Metadata for MetadataService {
    type ListVideosStream = BoxStream<'static, Result<ListVideosPart, Status>>;
    type GetLiveListStream = BoxStream<'static, Result<LiveListPart, Status>>;

    async fn propose(
        &self,
        request: Request<ProposeRequest>,
    ) -> Result<Response<ProposeReply>, Status> {
        let request = request.into_inner();
        let id = request_id(&request.request_id)?;
        let change = request.change.ok_or(Malformed::Missing("change"))?;
        let outcome = self.metadata.propose(id, change.try_into()?).await;
        let outcome = outcome.map_err(|error| failure(&error))?;
        Ok(Response::new(ProposeReply {
            outcome: Some(outcome.into()),
            // Read last, so that the change itself is included.
            position: self.raft.position().get(),
        }))
    }

    async fn get_video(
        &self,
        request: Request<GetVideoRequest>,
    ) -> Result<Response<GetVideoReply>, Status> {
        let id = video_id(&request.into_inner().id)?;
        // Read first, because the state may move on in the meantime.
        let before = self.raft.position();
        let video = self
            .metadata
            .video(id)
            .await
            .map_err(|error| failure(&error))?;
        // Only the leader finds nothing, and it applies every change before it says so.
        let position = match &video {
            Some(_) => before,
            None => self.raft.position(),
        };
        Ok(Response::new(GetVideoReply {
            video: video.map(|video| (&*video).into()),
            position: position.get(),
        }))
    }

    async fn get_processing(
        &self,
        request: Request<GetProcessingRequest>,
    ) -> Result<Response<GetProcessingReply>, Status> {
        let id = video_id(&request.into_inner().video_id)?;
        // The positions are taken as in `get_video`, for the same reasons.
        let before = self.raft.position();
        let processing = self
            .metadata
            .processing(id)
            .await
            .map_err(|error| failure(&error))?;
        let position = match &processing {
            Some(_) => before,
            None => self.raft.position(),
        };
        Ok(Response::new(GetProcessingReply {
            processing: processing.map(|processing| (&*processing).into()),
            position: position.get(),
        }))
    }

    async fn list_videos(
        &self,
        _: Request<ListVideosRequest>,
    ) -> Result<Response<Self::ListVideosStream>, Status> {
        let position = list_videos_part::Part::Position(self.raft.position().get());
        let videos = self
            .metadata
            .videos()
            .await
            .map_err(|error| failure(&error))?;
        let videos = videos.into_iter();
        let videos = videos.map(|video| list_videos_part::Part::Video((&*video).into()));
        let parts = iter::once(position).chain(videos);
        let parts = parts.map(|part| Ok(ListVideosPart { part: Some(part) }));
        Ok(Response::new(stream::iter(parts).boxed()))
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

    async fn get_news(
        &self,
        request: Request<NewsRequest>,
    ) -> Result<Response<proto::News>, Status> {
        let epoch = Epoch::new(request.into_inner().epoch);
        let news = self.check_ins.news(epoch).await;
        let news = news.map_err(|error| failure(&error))?;
        Ok(Response::new(news.into()))
    }

    async fn get_cluster_status(
        &self,
        _: Request<ClusterStatusRequest>,
    ) -> Result<Response<proto::ClusterStatus>, Status> {
        let status = self.check_ins.status().await;
        let status = status.map_err(|error| failure(&error))?;
        Ok(Response::new(status.into()))
    }

    async fn get_live_list(
        &self,
        request: Request<LiveListRequest>,
    ) -> Result<Response<Self::GetLiveListStream>, Status> {
        let known = request.into_inner().known.map(LogPosition::new);
        let list = self.live_lists.live_list(known).await;
        let (first, chunks) = match list.map_err(|error| failure(&error))? {
            Some(list) => {
                let chunks = list.as_bytes().clone();
                let header = LiveListHeader {
                    version: list.version().get(),
                    size: chunks.len() as u64,
                };
                (live_list_part::Part::Header(header), chunks)
            }
            None => (live_list_part::Part::Unchanged(Unchanged {}), Bytes::new()),
        };
        let parts = iter::once(first)
            .chain(pieces::split(chunks).map(live_list_part::Part::Data))
            .map(|part| Ok(LiveListPart { part: Some(part) }));
        Ok(Response::new(stream::iter(parts).boxed()))
    }
}
