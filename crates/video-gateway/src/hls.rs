//! Serves the playlists and segments of processed videos.

use std::sync::Arc;

use axum::{
    extract::{Path, State, rejection::PathRejection},
    http::{
        HeaderMap,
        header::{CACHE_CONTROL, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS},
    },
    response::{IntoResponse, Response},
};
use video_types::{
    Planned, PlaybackEvent, Processing, Progress, VersionNumber, VideoId, api::NODE_HEADER,
};

use crate::{
    FOR_GOOD, Gateway,
    error::ApiError,
    events::session,
    playlists::{self, File, Track},
};

const PLAYLIST: &str = "application/vnd.apple.mpegurl";

/// The next version changes it, so nobody may keep it.
pub(crate) async fn master(
    State(gateway): State<Gateway>,
    path: Result<Path<VideoId>, PathRejection>,
) -> Result<Response, ApiError> {
    let Path(id) = path?;
    let record = gateway.processing(id).await?;
    let playlist = planned(&record).and_then(playlists::master);
    let playlist = playlist.ok_or(ApiError::NothingToStream)?;
    Ok(answer(PLAYLIST, "no-store", playlist))
}

pub(crate) async fn track(
    State(gateway): State<Gateway>,
    path: Result<Path<(VideoId, VersionNumber, String)>, PathRejection>,
) -> Result<Response, ApiError> {
    let Path((id, version, name)) = path?;
    let track = name.strip_suffix(".m3u8").ok_or(ApiError::NoSuchAddress)?;
    let track = track.parse()?;
    let record = gateway.processing(id).await?;
    let playlist = planned(&record).and_then(|made| playlists::track(made, version, track));
    let playlist = playlist.ok_or(ApiError::NoSuchAddress)?;
    Ok(answer(PLAYLIST, FOR_GOOD, playlist))
}

pub(crate) async fn file(
    State(gateway): State<Gateway>,
    path: Result<Path<(VideoId, VersionNumber, String, String)>, PathRejection>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let Path((id, version, track, file)) = path?;
    let (track, file) = (track.parse()?, file.parse()?);
    let record = gateway.processing(id).await?;
    let chunk = planned(&record).and_then(|made| playlists::chunk(made, version, track, file));
    let chunk = chunk.ok_or(ApiError::NoSuchAddress)?;
    let homes = gateway.map.hot_list().homes(id);
    let copy = gateway.chunks.get(chunk, homes).await?;
    if let (Track::Picture(quality), File::Segment { number }) = (track, file)
        && let (Some(session), Ok(segment)) = (session(&headers), number.try_into())
    {
        let event = PlaybackEvent::SegmentSent {
            video: id,
            session,
            segment,
            quality,
            node: copy.node,
        };
        #[cfg(feature = "sim")]
        gateway.wait_for_log(&event).await;
        gateway.offer(&event);
    }
    let media_type = match track {
        Track::Sound => "audio/mp4",
        Track::Picture(_) => "video/mp4",
    };
    let node = [(NODE_HEADER, copy.node.to_string())];
    Ok((node, answer(media_type, FOR_GOOD, copy.data)).into_response())
}

fn answer(media_type: &str, lifetime: &str, body: impl IntoResponse) -> Response {
    let headers = [
        (CONTENT_TYPE, media_type),
        (CACHE_CONTROL, lifetime),
        (X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ];
    (headers, body).into_response()
}

fn planned(record: &Processing) -> Option<&Planned> {
    match &record.progress {
        Progress::Planned(planned) => Some(planned),
        Progress::Unplanned | Progress::Refused(_) => None,
    }
}

impl Gateway {
    pub(crate) async fn processing(&self, id: VideoId) -> Result<Arc<Processing>, ApiError> {
        if let Some(record) = self.metadata.processing(id).await? {
            return Ok(record);
        }
        self.video(id).await?;
        Err(ApiError::NothingToStream)
    }

    /// How many segments the picture has, in every size. `None` if there is nothing to stream yet.
    pub(crate) async fn segment_count(&self, id: VideoId) -> Result<Option<usize>, ApiError> {
        let Some(record) = self.metadata.processing(id).await? else {
            self.video(id).await?;
            return Ok(None);
        };
        Ok(planned(&record).and_then(playlists::segment_count))
    }
}
