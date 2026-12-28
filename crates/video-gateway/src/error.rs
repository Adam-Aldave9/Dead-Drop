use std::error::Error;

use axum::{
    Json,
    extract::rejection::{JsonRejection, PathRejection},
    http::{
        HeaderValue, StatusCode,
        header::{CACHE_CONTROL, CONTENT_RANGE},
    },
    response::{IntoResponse, Response},
};
use tokio::sync::AcquireError;
use tracing::{debug, error};
use video_env::{JobLost, TimedOut};
use video_types::{
    ChunkId, InvalidObject, MAX_CHUNKS, StoreError,
    api::{Failure, MOST_REPORTED_EVENTS, MissingParts},
};

use crate::playlists::InvalidAddress;

pub(crate) const MAX_TEXT: usize = 1024;

#[derive(Debug, thiserror::Error)]
pub(crate) enum ApiError {
    #[error("there is nothing at this address")]
    NoSuchAddress,
    #[error("this address does not support the method")]
    WrongMethod,
    #[error("{text}")]
    Malformed { status: StatusCode, text: String },
    #[error("Idempotency-Key must be 32 lower-case hex digits")]
    InvalidKey,
    #[error("this Idempotency-Key was already used for a different request")]
    ReusedKey,
    #[error("Video-Session must be 32 lower-case hex digits")]
    InvalidSession,
    #[error("Video-Owner-Key must be 32 lower-case hex digits")]
    InvalidOwnerKey,
    #[error("only whoever uploaded this video can do this")]
    NotTheUploader,
    #[error("this port cannot be used with a domain name")]
    DomainName,
    #[error("the upload is unknown or has expired")]
    NoSuchUpload,
    #[error("there is no such video")]
    NoSuchVideo,
    #[error("no version of this video is ready to stream")]
    NothingToStream,
    /// Not the same as 404, which tells the client that its upload has expired. It would then
    /// upload the video again.
    #[error("the upload is finished, and its video was deleted")]
    DeletedVideo,
    #[error("the body did not arrive in time")]
    TooSlow(#[from] TimedOut),
    #[error("the body was cut off")]
    CutOff(#[source] axum::Error),
    #[error("a part has at most {0} bytes")]
    PartTooLarge(u32),
    #[error("a part cannot be empty")]
    EmptyPart,
    #[error("a file has at most {MAX_CHUNKS} parts")]
    TooManyParts,
    #[error("a file has at most {0} bytes")]
    FileTooLarge(u64),
    #[error("part {part} has {size} bytes, but every part before the last needs {expected}")]
    WrongPartSize {
        part: usize,
        size: u32,
        expected: u32,
    },
    #[error("the {0} must have 1 to {MAX_TEXT} bytes")]
    TextLength(&'static str),
    #[error("the server lacks some of the parts")]
    MissingParts(Vec<ChunkId>),
    #[error("the parts do not make a file: {0}")]
    InvalidObject(#[from] InvalidObject),
    #[error("a report has at most {MOST_REPORTED_EVENTS} events")]
    TooManyEvents,
    #[error("the video has no segment {0}")]
    NoSuchSegment(u32),
    #[error("the range is outside the {size} bytes of the video")]
    OutsideVideo { size: u64 },
    #[error("this cluster has no analytics node")]
    NoAnalytics,
    #[error("the analytics node does not answer")]
    AnalyticsAway(#[source] Box<dyn Error + Send + Sync>),
    #[error("the analytics node has no current numbers")]
    NothingCounted,
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("the server could not finish the request")]
    JobLost(#[from] JobLost),
    #[error("the server is stopping")]
    Stopping(#[from] AcquireError),
}

impl ApiError {
    fn status(&self) -> StatusCode {
        match self {
            Self::Malformed { status, .. } => *status,
            Self::InvalidKey
            | Self::InvalidSession
            | Self::InvalidOwnerKey
            | Self::CutOff(_)
            | Self::EmptyPart => StatusCode::BAD_REQUEST,
            Self::NotTheUploader | Self::DomainName => StatusCode::FORBIDDEN,
            Self::NoSuchAddress
            | Self::NoSuchUpload
            | Self::NoSuchVideo
            | Self::NothingToStream => StatusCode::NOT_FOUND,
            Self::DeletedVideo => StatusCode::GONE,
            Self::WrongMethod => StatusCode::METHOD_NOT_ALLOWED,
            Self::TooSlow(_) => StatusCode::REQUEST_TIMEOUT,
            Self::MissingParts(_) => StatusCode::CONFLICT,
            Self::PartTooLarge(_)
            | Self::TooManyParts
            | Self::FileTooLarge(_)
            | Self::TooManyEvents => StatusCode::PAYLOAD_TOO_LARGE,
            Self::OutsideVideo { .. } => StatusCode::RANGE_NOT_SATISFIABLE,
            Self::ReusedKey
            | Self::WrongPartSize { .. }
            | Self::TextLength(_)
            | Self::NoSuchSegment(_)
            | Self::InvalidObject(_) => StatusCode::UNPROCESSABLE_ENTITY,
            Self::Store(StoreError::Full) => StatusCode::INSUFFICIENT_STORAGE,
            Self::Store(
                StoreError::NotFound(_) | StoreError::WrongHash(_) | StoreError::Failed(_),
            )
            | Self::JobLost(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::NoAnalytics
            | Self::AnalyticsAway(_)
            | Self::NothingCounted
            | Self::Store(StoreError::Unavailable(_))
            | Self::Stopping(_) => StatusCode::SERVICE_UNAVAILABLE,
        }
    }
}

impl ApiError {
    /// Everything else works without those counts, and every open page keeps asking for them.
    fn is_about_analytics(&self) -> bool {
        matches!(
            self,
            Self::NoAnalytics | Self::AnalyticsAway(_) | Self::NothingCounted
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = self.status();
        if self.is_about_analytics() {
            debug!(error = &self as &dyn Error, "cannot say what was counted");
        } else if status.is_server_error() {
            error!(error = &self as &dyn Error, %status, "a request failed");
        }
        let mut response = match self {
            Self::MissingParts(missing) => (status, Json(MissingParts { missing })).into_response(),
            Self::OutsideVideo { size } => {
                let size = [(CONTENT_RANGE, format!("bytes */{size}"))];
                (status, size, failure(&self)).into_response()
            }
            _ => (status, failure(&self)).into_response(),
        };
        // A gateway can hear of a new version late, and a cache must not keep its 404.
        let headers = response.headers_mut();
        headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
        response
    }
}

fn failure(error: &ApiError) -> Json<Failure> {
    Json(Failure {
        error: error.to_string(),
    })
}

impl From<InvalidAddress> for ApiError {
    fn from(_: InvalidAddress) -> Self {
        Self::NoSuchAddress
    }
}

impl From<PathRejection> for ApiError {
    fn from(rejection: PathRejection) -> Self {
        Self::Malformed {
            status: rejection.status(),
            text: rejection.body_text(),
        }
    }
}

impl From<JsonRejection> for ApiError {
    fn from(rejection: JsonRejection) -> Self {
        Self::Malformed {
            status: rejection.status(),
            text: rejection.body_text(),
        }
    }
}
