//! Takes what players say about their playback.

use axum::{
    Json,
    extract::{FromRequest, Path, Request, State, rejection::PathRejection},
    http::{HeaderMap, StatusCode},
};
use tracing::debug;
use video_types::{
    PlaybackEvent, SessionId, VideoId,
    api::{MOST_REPORTED_EVENTS, PlaybackReport, PlayerEvent},
};

use crate::{BODY_TIME, Gateway, error::ApiError, events::session};

pub(crate) const MOST_BYTES: usize = 16 * 1024;

pub(crate) async fn receive(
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
    let count = gateway.segment_count(video_id).await?;
    for segment in events.iter().flat_map(segments) {
        if segment as usize >= count.ok_or(ApiError::NothingToStream)? {
            return Err(ApiError::NoSuchSegment(segment));
        }
    }
    debug!(video = %video_id, %session, events = events.len(), "playback reported");
    for event in events {
        gateway.offer(&playback_event(video_id, session, event));
    }
    Ok(StatusCode::ACCEPTED)
}

fn playback_event(video: VideoId, session: SessionId, event: PlayerEvent) -> PlaybackEvent {
    match event {
        PlayerEvent::Start => PlaybackEvent::Started { video, session },
        PlayerEvent::Play { segment } => PlaybackEvent::SegmentPlayed {
            video,
            session,
            segment,
        },
        PlayerEvent::Stall { segment, millis } => PlaybackEvent::Stall {
            video,
            session,
            segment,
            millis,
        },
        PlayerEvent::Seek { from, to } => PlaybackEvent::Seek {
            video,
            session,
            from,
            to,
        },
    }
}

fn segments(event: &PlayerEvent) -> impl Iterator<Item = u32> + use<> {
    let segments = match *event {
        PlayerEvent::Start => [None, None],
        PlayerEvent::Play { segment } | PlayerEvent::Stall { segment, .. } => [Some(segment), None],
        PlayerEvent::Seek { from, to } => [Some(from), Some(to)],
    };
    segments.into_iter().flatten()
}
