//! Passes on what the analytics node has counted. Nothing else waits for that node.

use std::time::Duration;

use axum::{
    Json,
    extract::{Path, State, rejection::PathRejection},
};
use reel_types::{
    Analytics, Reply, VideoId,
    api::{HotVideoViewers, Replays, Timeline, TimelineEvent},
};

use crate::{Gateway, error::ApiError};

const LONGEST_WAIT: Duration = Duration::from_secs(2);

pub(crate) async fn viewers(
    State(gateway): State<Gateway>,
) -> Result<Json<HotVideoViewers>, ApiError> {
    let videos: Vec<_> = gateway.map.hot_list().videos.iter().copied().collect();
    let asked = videos.clone();
    let viewers = gateway.ask(|analytics| analytics.viewers(asked)).await?;
    let viewers = videos.into_iter().zip(viewers).collect();
    Ok(Json(HotVideoViewers { viewers }))
}

pub(crate) async fn replays(
    State(gateway): State<Gateway>,
    path: Result<Path<VideoId>, PathRejection>,
) -> Result<Json<Replays>, ApiError> {
    let Path(id) = path?;
    let segments = gateway.segment_count(id).await?;
    let played = gateway.ask(|analytics| analytics.plays(id)).await?;
    let plays = (0..).take(segments);
    let plays = plays.map(|segment| played.get(&segment).copied().unwrap_or_default());
    Ok(Json(Replays {
        plays: plays.collect(),
    }))
}

pub(crate) async fn timeline(State(gateway): State<Gateway>) -> Result<Json<Timeline>, ApiError> {
    let events = gateway.ask(|analytics| analytics.timeline()).await?;
    let events = events.into_iter().map(|event| TimelineEvent {
        at: event.at,
        change: event.change,
    });
    Ok(Json(Timeline {
        events: events.collect(),
    }))
}

impl Gateway {
    async fn ask<'a, T>(
        &'a self,
        question: impl FnOnce(&'a dyn Analytics) -> Reply<'a, Option<T>>,
    ) -> Result<T, ApiError> {
        let analytics = self.analytics.as_deref().ok_or(ApiError::NoAnalytics)?;
        let answer = self.env.timeout(LONGEST_WAIT, question(analytics)).await;
        let answer = answer.map_err(|timed_out| ApiError::AnalyticsAway(timed_out.into()))?;
        let answer = answer.map_err(|error| ApiError::AnalyticsAway(error.into()))?;
        answer.ok_or(ApiError::NothingCounted)
    }
}
