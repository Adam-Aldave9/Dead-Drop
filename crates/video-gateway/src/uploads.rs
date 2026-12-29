use std::{collections::BTreeSet, sync::Arc};

use axum::{
    Json,
    body::{Body, Bytes, HttpBody},
    extract::{FromRequest, Path, Request, State, rejection::PathRejection},
    http::{HeaderMap, StatusCode},
};
use http_body_util::BodyExt;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::{debug, info};
use video_env::Env;
use video_types::{
    Change, ChunkId, FileKind, Homes, MAX_CHUNKS, Object, Outcome, OwnerHash, RequestId, UploadId,
    api::{CommitUpload, Limits, OpenedUpload, StoredPart, VideoInfo},
};

use crate::{
    BODY_TIME, Gateway,
    error::{ApiError, MAX_TEXT},
    owner,
};

pub(crate) async fn limits(State(gateway): State<Gateway>) -> Json<Limits> {
    Json(Limits {
        largest_file: gateway.sizes.largest_file,
    })
}

pub(crate) async fn open(
    State(gateway): State<Gateway>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<OpenedUpload>), ApiError> {
    let request_id = gateway.request_id(&headers)?;
    let opening = gateway.metadata.propose(request_id, Change::OpenUpload);
    let upload = match opening.await? {
        Outcome::UploadOpened(upload) => upload,
        Outcome::VideoCommitted(_)
        | Outcome::NoSuchUpload
        | Outcome::VideoDeleted(_)
        | Outcome::NoSuchVideo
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
    };
    info!(upload = %upload.id, "upload opened");
    let opened = OpenedUpload {
        id: upload.id,
        deadline: upload.deadline,
        part_size: gateway.sizes.part,
    };
    Ok((StatusCode::CREATED, Json(opened)))
}

pub(crate) async fn store_part(
    State(gateway): State<Gateway>,
    path: Result<Path<(UploadId, usize)>, PathRejection>,
    body: Body,
) -> Result<Json<StoredPart>, ApiError> {
    let Path((upload_id, number)) = path?;
    if number >= MAX_CHUNKS {
        return Err(ApiError::TooManyParts);
    }
    // Read first: a client that is refused while it still sends may never see the answer.
    let slots = &gateway.part_slots;
    let data = read_part(&gateway.env, slots, body, gateway.sizes.part).await?;
    let before = (number as u64).saturating_mul(gateway.sizes.part.into());
    gateway.check_size(before.saturating_add(data.len() as u64))?;
    gateway.check_upload(upload_id).await?;

    let hashed = data.clone();
    let hash = gateway.env.blocking(move || ChunkId::of(&hashed)).await?;
    gateway.chunks.put(hash, data).await?;
    debug!(upload = %upload_id, part = number, chunk = %hash, "part stored");
    Ok(Json(StoredPart { hash }))
}

pub(crate) async fn commit(
    State(gateway): State<Gateway>,
    path: Result<Path<UploadId>, PathRejection>,
    headers: HeaderMap,
    request: Request,
) -> Result<Json<VideoInfo>, ApiError> {
    let Path(upload_id) = path?;
    let request_id = gateway.request_id(&headers)?;
    let owner = owner::key(&headers)?.map(|key| OwnerHash::of(&key));
    let body = Json::<CommitUpload>::from_request(request, &());
    let Json(commit) = gateway.env.timeout(BODY_TIME, body).await??;
    check_text("title", &commit.title)?;
    check_text("name", &commit.name)?;
    check_text("media type", &commit.media_type)?;

    let object = gateway.object(upload_id, commit.parts).await?;
    let kind = gateway.kind(&object, &commit.media_type).await?;
    let change = Change::CommitVideo {
        upload_id,
        title: commit.title,
        name: commit.name,
        media_type: commit.media_type,
        kind,
        object,
        owner,
    };
    let id = match gateway.metadata.propose(request_id, change).await? {
        Outcome::VideoCommitted(id) => id,
        Outcome::NoSuchUpload => return Err(ApiError::NoSuchUpload),
        Outcome::UploadOpened(_)
        | Outcome::VideoDeleted(_)
        | Outcome::NoSuchVideo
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
    };
    info!(upload = %upload_id, video = %id, "video committed");
    match gateway.metadata.video(id).await? {
        Some(video) => Ok(Json(VideoInfo::from(&*video))),
        None => Err(ApiError::DeletedVideo),
    }
}

impl Gateway {
    pub(crate) fn request_id(&self, headers: &HeaderMap) -> Result<RequestId, ApiError> {
        match headers.get("idempotency-key") {
            None => Ok(RequestId::from_bytes(self.env.random_bytes())),
            Some(key) => key
                .to_str()
                .ok()
                .and_then(|key| key.parse().ok())
                .ok_or(ApiError::InvalidKey),
        }
    }

    async fn check_upload(&self, id: UploadId) -> Result<(), ApiError> {
        match self.metadata.upload(id).await? {
            Some(_) => Ok(()),
            None => Err(ApiError::NoSuchUpload),
        }
    }

    fn check_size(&self, file: u64) -> Result<(), ApiError> {
        let largest = self.sizes.largest_file;
        if file > largest {
            return Err(ApiError::FileTooLarge(largest));
        }
        Ok(())
    }

    /// Takes the sizes from the chunk store, because a client could get them wrong.
    async fn object(&self, upload_id: UploadId, parts: Vec<ChunkId>) -> Result<Object, ApiError> {
        if parts.len() > MAX_CHUNKS {
            return Err(ApiError::TooManyParts);
        }
        // Even if the last part is tiny. This way, a client learns it before it sends anything.
        let full = parts.len().saturating_sub(1) as u64;
        let full = full.saturating_mul(self.sizes.part.into());
        self.check_size(full.saturating_add(1))?;
        let confirmed = self.chunks.confirm(parts.clone()).await?;
        let mut seen = BTreeSet::new();
        let missing: Vec<_> = parts
            .iter()
            .zip(&confirmed)
            .filter(|(part, size)| size.is_none() && seen.insert(**part))
            .map(|(part, _)| *part)
            .collect();
        if !missing.is_empty() {
            self.check_upload(upload_id).await?;
            return Err(ApiError::MissingParts(missing));
        }

        let sizes: Vec<_> = confirmed.into_iter().flatten().collect();
        if let Some((_, full)) = sizes.split_last()
            && let Some((part, size)) = full
                .iter()
                .enumerate()
                .find(|(_, size)| **size != self.sizes.part)
        {
            return Err(ApiError::WrongPartSize {
                part,
                size: *size,
                expected: self.sizes.part,
            });
        }
        let size = sizes.into_iter().map(u64::from).sum();
        self.check_size(size)?;
        Ok(Object::new(size, self.sizes.part, parts)?)
    }

    /// Call this once the chunks are confirmed, so that at least two nodes can answer. Every
    /// gateway decides the same, because it depends only on the bytes and on what was declared.
    async fn kind(&self, object: &Object, declared: &str) -> Result<FileKind, ApiError> {
        let Some(first) = object.chunks().first() else {
            return Ok(FileKind::recognize(&[], declared));
        };
        let _slot = self.part_slots.acquire().await?;
        let copy = self.chunks.get(*first, Homes::Three).await?;
        Ok(FileKind::recognize(&copy.data, declared))
    }
}

/// Keeps its slot until the last copy of the data is gone. A write to disk goes on after
/// its client has left, and its data has to count until then.
struct Part {
    data: Vec<u8>,
    _slot: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for Part {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

async fn read_part(
    env: &Env,
    slots: &Arc<Semaphore>,
    body: Body,
    limit: u32,
) -> Result<Bytes, ApiError> {
    let slot = Arc::clone(slots).acquire_owned().await?;
    let data = env.timeout(BODY_TIME, read_all(body, limit)).await??;
    if data.is_empty() {
        return Err(ApiError::EmptyPart);
    }
    Ok(Bytes::from_owner(Part { data, _slot: slot }))
}

async fn read_all(mut body: Body, limit: u32) -> Result<Vec<u8>, ApiError> {
    let expected = body.size_hint().lower();
    if expected > u64::from(limit) {
        return Err(ApiError::PartTooLarge(limit));
    }
    let mut data = Vec::with_capacity(expected as usize);
    while let Some(frame) = body.frame().await {
        if let Ok(bytes) = frame.map_err(ApiError::CutOff)?.into_data() {
            if data.len() + bytes.len() > limit as usize {
                return Err(ApiError::PartTooLarge(limit));
            }
            data.extend_from_slice(&bytes);
        }
    }
    Ok(data)
}

fn check_text(name: &'static str, text: &str) -> Result<(), ApiError> {
    if (1..=MAX_TEXT).contains(&text.len()) {
        Ok(())
    } else {
        Err(ApiError::TextLength(name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_part_takes_up_a_slot_until_its_data_is_gone() {
        let slots = Arc::new(Semaphore::new(1));
        let env = Env::real();
        let reading = read_part(&env, &slots, Body::from("data"), 4);
        let part = reading.await.unwrap();
        let being_written = part.slice(1..);
        drop(part);
        assert_eq!(slots.available_permits(), 0);
        drop(being_written);
        assert_eq!(slots.available_permits(), 1);
    }
}
