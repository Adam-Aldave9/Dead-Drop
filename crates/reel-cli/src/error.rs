use std::{error::Error, io};

use hyper::{StatusCode, http};
use reel_env::{JobLost, TimedOut};
use reel_types::MAX_CHUNKS;
use tokio::task::JoinError;

#[derive(Debug, thiserror::Error)]
pub enum PutError {
    #[error("cannot read the file")]
    Unreadable(#[source] io::Error),
    #[error("the file is empty")]
    Empty,
    #[error("the file does not fit into {MAX_CHUNKS} parts of {part_size} bytes")]
    TooLarge { part_size: u32 },
    #[error("the file changed during the upload; run the command again once it no longer changes")]
    Changed,
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error("no progress for two minutes; run the command again to send the rest")]
    Stalled(#[source] RequestError),
    #[error("the server asks for parts of {0} bytes")]
    PartSize(u32),
    #[error("cannot understand the server")]
    Json(#[from] serde_json::Error),
    #[error("cannot build a request")]
    Request(#[from] http::Error),
    #[error(transparent)]
    JobLost(#[from] JobLost),
}

#[derive(Debug, thiserror::Error)]
pub enum StatusError {
    #[error(transparent)]
    Failed(#[from] RequestError),
    #[error("cannot understand the server")]
    Json(#[from] serde_json::Error),
    #[error("cannot build a request")]
    Request(#[from] http::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum WatchError {
    #[error("the video stopped, because the server no longer sends it")]
    Stopped(#[source] RequestError),
    #[error("the video does not come in this quality")]
    NoSuchQuality,
    #[error(transparent)]
    Playlist(#[from] InvalidPlaylist),
    #[error("cannot build a request")]
    Request(#[from] http::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    #[error("cannot list the videos")]
    NoList(#[from] StatusError),
    #[error("no video has the ID or the title {0}")]
    NoSuchVideo(String),
    #[error("everyone would leave before all viewers have started")]
    TooShort,
    #[error("a viewer broke off")]
    Lost(#[from] JoinError),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("cannot understand the playlist {path}")]
pub struct InvalidPlaylist {
    pub path: String,
}

/// A failure that may pass, so the request is sent again.
#[derive(Debug, thiserror::Error)]
pub enum RequestError {
    #[error("cannot reach the server")]
    Unreachable(#[source] io::Error),
    #[error("the connection was cut")]
    Cut(#[source] Box<dyn Error + Send + Sync>),
    #[error("the server did not answer in time")]
    TooSlow(#[from] TimedOut),
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error("the server lost parts that it had stored")]
    LostParts,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the server answered {status}: {reason}")]
pub struct Refusal {
    pub status: StatusCode,
    pub reason: String,
}
