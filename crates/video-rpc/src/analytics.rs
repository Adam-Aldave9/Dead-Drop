use std::{sync::Arc, time::Duration};

use tonic::{Request, Response, Status};
use video_env::Env;
use video_types::{Analytics, ClusterEvent, Event, Logged, Reply, Totals, VideoId, VideoStats};

use crate::{
    InvalidAddress, Malformed, RpcError,
    convert::{bytes, video_id},
    link::Link,
    proto::{
        self, CountViewersReply, CountViewersRequest, GetStatsReply, GetStatsRequest,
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

    async fn stats(&self, video: VideoId) -> Result<Option<VideoStats>, RpcError> {
        let request = GetStatsRequest {
            video_id: bytes(video.as_bytes()),
        };
        let mut client = AnalyticsClient::new(self.link.channel());
        let asking = async { Ok(client.get_stats(request).await?.into_inner()) };
        let GetStatsReply { stats } = self.link.once(ANSWER_TIME, asking).await?;
        Ok(stats.map(|stats| VideoStats {
            viewers: stats.viewers,
            totals: Totals {
                views: stats.views,
                stalls: stats.stalls,
                stalled_millis: stats.stalled_millis,
                downloads: stats.downloads,
            },
            plays: stats.plays.into_iter().collect(),
        }))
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

    fn stats(&self, video: VideoId) -> Reply<'_, Option<VideoStats>> {
        Box::pin(async move { Ok(self.stats(video).await?) })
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

    async fn get_stats(
        &self,
        request: Request<GetStatsRequest>,
    ) -> Result<Response<GetStatsReply>, Status> {
        let video = video_id(&request.into_inner().video_id)?;
        let stats = self.0.stats(video).await;
        let stats = stats.map_err(|error| failure(&error))?;
        let stats = stats.map(|stats| {
            let VideoStats {
                viewers,
                totals,
                plays,
            } = stats;
            proto::Stats {
                viewers,
                views: totals.views,
                stalls: totals.stalls,
                stalled_millis: totals.stalled_millis,
                downloads: totals.downloads,
                plays: plays.into_iter().collect(),
            }
        });
        Ok(Response::new(GetStatsReply { stats }))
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
