use axum::http::HeaderMap;
use video_types::{OwnerHash, OwnerKey, Video, VideoId, api::OWNER_HEADER};

use crate::{Gateway, error::ApiError, port::Port};

/// The key that the client has sent, if any.
pub(crate) fn key(headers: &HeaderMap) -> Result<Option<OwnerKey>, ApiError> {
    let Some(key) = headers.get(OWNER_HEADER) else {
        return Ok(None);
    };
    let key = key.to_str().ok().and_then(|key| key.parse().ok());
    key.map(Some).ok_or(ApiError::InvalidOwnerKey)
}

pub(crate) fn is_of(key: &OwnerKey, video: &Video) -> bool {
    video.owner == Some(OwnerHash::of(key))
}

impl Gateway {
    /// Refuses a change of the video, unless it comes from its uploader or through the admin port.
    /// An owner never changes, so it does not matter if this node is a little behind.
    pub(crate) async fn check_owner(
        &self,
        id: VideoId,
        headers: &HeaderMap,
    ) -> Result<(), ApiError> {
        match self.port {
            Port::Admin => Ok(()),
            Port::Public => {
                let key = key(headers)?;
                let video = self.video(id).await?;
                match key {
                    Some(key) if is_of(&key, &video) => Ok(()),
                    Some(_) | None => Err(ApiError::NotTheUploader),
                }
            }
        }
    }
}
