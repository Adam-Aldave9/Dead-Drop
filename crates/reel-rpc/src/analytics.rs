use std::{collections::BTreeMap, sync::Arc, time::Duration};

use reel_env::Env;
use reel_types::{Analytics, ClusterEvent, Event, Logged, Reply, VideoId};
use tonic::{Request, Response, Status};

use crate::{
    InvalidAddress, Malformed, RpcError,
    convert::{bytes, video_id},
    link::Link,
    proto::{
        self, CountViewersReply, CountViewersRequest, GetPlaysReply, GetPlaysRequest,
        GetTimelineReply, GetTimelineRequest, analytics_client::AnalyticsClient, analytics_server,
    },
    server::failure,
};

/// Whoever waits is a person in front of a page, which leaves out what does not come in time.
const ANSWER_TIME: Duration = Duration::from_secs(2);

/// What the node that counts the events has found out.
pub struct RemoteAnalytics {
    link: Link,
}

impl RemoteAnalytics {
    /// Call this on a Tokio runtime. It connects once there is something to ask.
    pub fn new(env: Env, address: &str) -> Result<Self, InvalidAddress> {
        Ok(Self {
            link: Link::new(env, address)?,
        })
    }

    async fn viewers(&self, videos: Vec<VideoId>) -> Result<Option<Vec<u64>>, RpcError> {
        let expected = videos.len();
        let request = CountViewersRequest {
            video_ids: videos.iter().map(|id| bytes(id.as_bytes())).collect(),
        };
        let mut client = AnalyticsClient::new(self.link.channel());
        let asking = async { Ok(client.count_viewers(request).await?.into_inner()) };
        let CountViewersReply { viewers } = self.link.once(ANSWER_TIME, asking).await?;
        let counts = viewers.map(|viewers| viewers.counts);
        match counts {
            Some(counts) if counts.len() != expected => Err(Malformed::AnswerCount {
                expected,
                actual: counts.len(),
            }
            .into()),
            counts => Ok(counts),
        }
    }

    async fn plays(&self, video: VideoId) -> Result<Option<BTreeMap<u32, u64>>, RpcError> {
        let request = GetPlaysRequest {
            video_id: bytes(video.as_bytes()),
        };
        let mut client = AnalyticsClient::new(self.link.channel());
        let asking = async { Ok(client.get_plays(request).await?.into_inner()) };
        let GetPlaysReply { plays } = self.link.once(ANSWER_TIME, asking).await?;
        Ok(plays.map(|plays| plays.counts.into_iter().collect()))
    }

    async fn timeline(&self) -> Result<Option<Vec<Logged<ClusterEvent>>>, RpcError> {
        let mut client = AnalyticsClient::new(self.link.channel());
        let asking = async {
            Ok(client
                .get_timeline(GetTimelineRequest {})
                .await?
                .into_inner())
        };
        let GetTimelineReply { timeline } = self.link.once(ANSWER_TIME, asking).await?;
        Ok(timeline.map(|timeline| {
            let events = timeline.events.iter();
            events
                .filter_map(|event| Event::from_bytes(event).ok())
                .collect()
        }))
    }
}

impl Analytics for RemoteAnalytics {
    fn viewers(&self, videos: Vec<VideoId>) -> Reply<'_, Option<Vec<u64>>> {
        Box::pin(async move { Ok(self.viewers(videos).await?) })
    }

    fn plays(&self, video: VideoId) -> Reply<'_, Option<BTreeMap<u32, u64>>> {
        Box::pin(async move { Ok(self.plays(video).await?) })
    }

    fn timeline(&self) -> Reply<'_, Option<Vec<Logged<ClusterEvent>>>> {
        Box::pin(async move { Ok(self.timeline().await?) })
    }
}

pub(crate) struct AnalyticsService(pub(crate) Arc<dyn Analytics>);

#[tonic::async_trait]
impl analytics_server::Analytics for AnalyticsService {
    async fn count_viewers(
        &self,
        request: Request<CountViewersRequest>,
    ) -> Result<Response<CountViewersReply>, Status> {
        let videos = request.into_inner().video_ids;
        let videos: Vec<_> = videos.iter().map(video_id).collect::<Result<_, _>>()?;
        let viewers = self.0.viewers(videos).await;
        let viewers = viewers.map_err(|error| failure(&error))?;
        Ok(Response::new(CountViewersReply {
            viewers: viewers.map(|counts| proto::Viewers { counts }),
        }))
    }

    async fn get_plays(
        &self,
        request: Request<GetPlaysRequest>,
    ) -> Result<Response<GetPlaysReply>, Status> {
        let video = video_id(&request.into_inner().video_id)?;
        let plays = self.0.plays(video).await;
        let plays = plays.map_err(|error| failure(&error))?;
        Ok(Response::new(GetPlaysReply {
            plays: plays.map(|plays| proto::Plays {
                counts: plays.into_iter().collect(),
            }),
        }))
    }

    async fn get_timeline(
        &self,
        _: Request<GetTimelineRequest>,
    ) -> Result<Response<GetTimelineReply>, Status> {
        let timeline = self.0.timeline().await;
        let timeline = timeline.map_err(|error| failure(&error))?;
        let events = timeline.map(|events| {
            let events = events.iter().map(Event::to_bytes);
            events.collect::<Result<_, _>>()
        });
        let events = events.transpose();
        let events = events.map_err(|error| Status::internal(error.to_string()))?;
        Ok(Response::new(GetTimelineReply {
            timeline: events.map(|events| proto::Timeline { events }),
        }))
    }
}
