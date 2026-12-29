use std::{cmp::Reverse, error::Error, ops::Range, sync::Arc};

use axum::{
    Json,
    body::Body,
    extract::{Path, State, rejection::PathRejection},
    http::{
        HeaderMap, Method, StatusCode,
        header::{
            ACCEPT_RANGES, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_RANGE, CONTENT_TYPE, ETAG,
            X_CONTENT_TYPE_OPTIONS,
        },
    },
    response::{IntoResponse, Response},
};
use tracing::{info, warn};
use video_types::{
    Change, Outcome, PlaybackEvent, Video, VideoId,
    api::{ProcessingStatus, VideoDetails, VideoInfo, VideoList},
};

use crate::{
    Gateway,
    attachment::{attachment, without_parameters},
    error::ApiError,
    owner,
    playback::Playback,
    range,
};

const VIDEO_TYPES: [&str; 9] = [
    "video/mp2t",
    "video/mp4",
    "video/mpeg",
    "video/ogg",
    "video/quicktime",
    "video/webm",
    "video/x-m4v",
    "video/x-matroska",
    "video/x-msvideo",
];

pub(crate) async fn list(State(gateway): State<Gateway>) -> Result<Json<VideoList>, ApiError> {
    let mut videos = gateway.metadata.videos().await?;
    videos.sort_by_key(|video| Reverse((video.created_at, video.id)));
    let videos = videos.iter().map(|video| VideoInfo::from(&**video));
    Ok(Json(VideoList {
        videos: videos.collect(),
    }))
}

pub(crate) async fn show(
    State(gateway): State<Gateway>,
    path: Result<Path<VideoId>, PathRejection>,
    headers: HeaderMap,
) -> Result<Json<VideoDetails>, ApiError> {
    let Path(id) = path?;
    let key = owner::key(&headers)?;
    let video = gateway.video(id).await?;
    let processing = match gateway.metadata.processing(id).await {
        Ok(record) => Some(ProcessingStatus::new(record.as_deref())),
        // The original can be played all the same, for example during an update of the nodes.
        Err(error) => {
            let error = &error as &dyn Error;
            warn!(video = %id, error, "cannot look up the processing of a video");
            None
        }
    };
    Ok(Json(VideoDetails {
        video: VideoInfo::from(&*video),
        processing,
        yours: key.map(|key| owner::is_of(&key, &video)),
    }))
}

pub(crate) async fn original(
    State(gateway): State<Gateway>,
    path: Result<Path<VideoId>, PathRejection>,
    method: Method,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let Path(id) = path?;
    let video = gateway.video(id).await?;
    let requested = range::requested(&method, &headers, video.original.size(), None)?;
    Ok(file(gateway, video, requested))
}

/// The original as a file with a name. It has a version, because a browser starts over after a
/// break if it cannot tell that the file is still the same.
pub(crate) async fn download(
    State(gateway): State<Gateway>,
    path: Result<Path<VideoId>, PathRejection>,
    method: Method,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let Path(id) = path?;
    let video = gateway.video(id).await?;
    let name = attachment(&video.title, &video.media_type);
    let version = format!("\"{}\"", video.original.id());
    let size = video.original.size();
    let requested = range::requested(&method, &headers, size, Some(&version))?;
    // The rest of a file that broke off belongs to a download that has been counted.
    let is_new = requested.as_ref().is_none_or(|bytes| bytes.start == 0);
    if method == Method::GET && is_new {
        gateway.offer(&PlaybackEvent::Downloaded { video: id });
    }
    let answer = file(gateway, video, requested);
    let more = [
        (CONTENT_DISPOSITION, name),
        (ETAG, version),
        // Because of the version, a browser would otherwise keep a second copy.
        (CACHE_CONTROL, "no-store".to_owned()),
    ];
    Ok((more, answer).into_response())
}

fn file(gateway: Gateway, video: Arc<Video>, requested: Option<Range<u64>>) -> Response {
    let size = video.original.size();
    let (status, bytes, content_range) = match requested {
        None => (StatusCode::OK, 0..size, None),
        Some(bytes) => {
            let value = format!("bytes {}-{}/{size}", bytes.start, bytes.end - 1);
            (
                StatusCode::PARTIAL_CONTENT,
                bytes,
                Some([(CONTENT_RANGE, value)]),
            )
        }
    };
    let headers = [
        (ACCEPT_RANGES, "bytes"),
        (CONTENT_TYPE, safe_type(&video.media_type)),
        (X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ];
    let body = Body::new(Playback::new(gateway.chunks, video, bytes));
    (status, headers, content_range, body).into_response()
}

/// Removes only the manifest. The chunks stay on the disks.
pub(crate) async fn delete(
    State(gateway): State<Gateway>,
    path: Result<Path<VideoId>, PathRejection>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let Path(video_id) = path?;
    let request_id = gateway.request_id(&headers)?;
    gateway.check_owner(video_id, &headers).await?;
    let change = Change::DeleteVideo { video_id };
    match gateway.metadata.propose(request_id, change).await? {
        Outcome::VideoDeleted(id) if id == video_id => {}
        Outcome::NoSuchVideo => return Err(ApiError::NoSuchVideo),
        Outcome::VideoDeleted(_)
        | Outcome::UploadOpened(_)
        | Outcome::VideoCommitted(_)
        | Outcome::NoSuchUpload
        | Outcome::ClusterMapUpdated(_)
        | Outcome::WrongEpoch(_)
        | Outcome::ProcessingStarted
        | Outcome::JobsRenewed
        | Outcome::LeaseGranted(_)
        | Outcome::LeaseRefused
        | Outcome::JobCompleted
        | Outcome::JobRequeued
        | Outcome::JobFailed
        | Outcome::LeaseOver
        | Outcome::OutputRefused
        | Outcome::HeatSet
        | Outcome::OutdatedWindow
        | Outcome::HotListFull
        | Outcome::WindowAhead
        | Outcome::EventsMarked => return Err(ApiError::ReusedKey),
    }
    info!(video = %video_id, "video deleted");
    Ok(StatusCode::NO_CONTENT)
}

/// Starts what has not started yet, and repeats the jobs that were given up.
pub(crate) async fn process(
    State(gateway): State<Gateway>,
    path: Result<Path<VideoId>, PathRejection>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let Path(video_id) = path?;
    let request_id = gateway.request_id(&headers)?;
    gateway.check_owner(video_id, &headers).await?;
    let change = Change::StartProcessing { video_id };
    match gateway.metadata.propose(request_id, change).await? {
        Outcome::ProcessingStarted => {}
        Outcome::NoSuchVideo => return Err(ApiError::NoSuchVideo),
        Outcome::VideoDeleted(_)
        | Outcome::UploadOpened(_)
        | Outcome::VideoCommitted(_)
        | Outcome::NoSuchUpload
        | Outcome::ClusterMapUpdated(_)
        | Outcome::WrongEpoch(_)
        | Outcome::JobsRenewed
        | Outcome::LeaseGranted(_)
        | Outcome::LeaseRefused
        | Outcome::JobCompleted
        | Outcome::JobRequeued
        | Outcome::JobFailed
        | Outcome::LeaseOver
        | Outcome::OutputRefused
        | Outcome::HeatSet
        | Outcome::OutdatedWindow
        | Outcome::HotListFull
        | Outcome::WindowAhead
        | Outcome::EventsMarked => return Err(ApiError::ReusedKey),
    }
    info!(video = %video_id, "processing requested");
    Ok(StatusCode::ACCEPTED)
}

impl Gateway {
    pub(crate) async fn video(&self, id: VideoId) -> Result<Arc<Video>, ApiError> {
        self.metadata.video(id).await?.ok_or(ApiError::NoSuchVideo)
    }
}

/// The client chose the type, and a browser would run a script in a file sent as HTML.
fn safe_type(claimed: &str) -> &'static str {
    let claimed = without_parameters(claimed);
    VIDEO_TYPES
        .into_iter()
        .find(|known| known.eq_ignore_ascii_case(claimed))
        .unwrap_or("application/octet-stream")
}
