//! Checks what players say about their playback.

use axum::{
    Json,
    extract::{FromRequest, Path, Request, State, rejection::PathRejection},
    http::{HeaderMap, StatusCode},
};
use reel_types::{
    SessionId, VideoId,
    api::{MOST_REPORTED_EVENTS, PlaybackReport, PlayerEvent, SESSION_HEADER},
};
use tracing::debug;

use crate::{BODY_TIME, Gateway, error::ApiError, hls::planned, playlists::segment_count};

pub(crate) const MOST_BYTES: usize = 16 * 1024;

pub(crate) async fn check(
    State(gateway): State<Gateway>,
    path: Result<Path<VideoId>, PathRejection>,
    headers: HeaderMap,
    request: Request,
) -> Result<StatusCode, ApiError> {
    let Path(video_id) = path?;
    let body = Json::<PlaybackReport>::from_request(request, &());
    let Json(PlaybackReport { events }) = gateway.env.timeout(BODY_TIME, body).await??;
    let session = session(&headers).ok_or(ApiError::InvalidSession)?;
    if events.len() > MOST_REPORTED_EVENTS {
        return Err(ApiError::TooManyEvents);
    }
    let record = gateway.processing(video_id).await?;
    let count = planned(&record).and_then(segment_count);
    let count = count.ok_or(ApiError::NothingToStream)?;
    let mut segments = events.iter().flat_map(segments);
    if let Some(unknown) = segments.find(|&segment| segment as usize >= count) {
        return Err(ApiError::NoSuchSegment(unknown));
    }
    debug!(video = %video_id, %session, events = events.len(), "playback reported");
    Ok(StatusCode::ACCEPTED)
}

fn session(headers: &HeaderMap) -> Option<SessionId> {
    headers.get(SESSION_HEADER)?.to_str().ok()?.parse().ok()
}

fn segments(event: &PlayerEvent) -> impl Iterator<Item = u32> + use<> {
    let (one, other) = match *event {
        PlayerEvent::Play { segment } | PlayerEvent::Stall { segment, .. } => (segment, None),
        PlayerEvent::Seek { from, to } => (from, Some(to)),
    };
    [Some(one), other].into_iter().flatten()
}
