use std::{
    collections::BTreeSet,
    ffi::OsStr,
    path::Path,
    sync::{
        Mutex, MutexGuard, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
};

use bytes::Bytes;
use hyper::StatusCode;
use video_env::Env;
use video_types::{
    ChunkId, OwnerKey, UploadId,
    api::{CommitUpload, MissingParts, OpenedUpload, StoredPart, VideoInfo},
};

use crate::{Gateway, Gateways, PutError, RequestError, client::Client, source::Source};

#[derive(Debug)]
pub enum Progress<'a> {
    /// Reading the file, to find out which parts the server lacks.
    Read { parts: usize, of: usize },
    /// `of` counts only the parts that the server lacked.
    Sent { parts: usize, of: usize },
    /// Something failed, and is tried again after a pause.
    Waiting(&'a RequestError),
}

#[derive(Debug)]
pub struct Uploaded {
    pub video: VideoInfo,
    /// The one that answered last, so the video can be played through it.
    pub gateway: Gateway,
    /// Whoever has it can delete the video. The server does not know it.
    pub key: OwnerKey,
}

/// Uploads a file as a new video. When a gateway fails, the next one takes over. If this
/// fails, calling it again sends only the parts that the server still lacks.
pub async fn put(
    env: Env,
    gateways: Gateways,
    path: &Path,
    report: impl Fn(Progress<'_>) + Send + Sync + 'static,
) -> Result<Uploaded, PutError> {
    let put = Put {
        source: Source::open(env.clone(), path.to_owned()).await?,
        key: OwnerKey::from_bytes(env.random_bytes()),
        client: Client::new(env, gateways, Box::new(report)),
        title: path
            .file_stem()
            .unwrap_or_default()
            .to_string_lossy()
            .into(),
        name: path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into(),
        media_type: media_type(path),
        stored: Mutex::default(),
    };
    let video = put.run().await?;
    Ok(Uploaded {
        video,
        gateway: put.client.gateway().clone(),
        key: put.key,
    })
}

struct Put {
    source: Source,
    key: OwnerKey,
    client: Client,
    title: String,
    name: String,
    media_type: &'static str,
    /// The parts that this run has sent.
    stored: Mutex<BTreeSet<ChunkId>>,
}

struct Parts {
    size: u32,
    hashes: Vec<ChunkId>,
}

impl Put {
    async fn run(&self) -> Result<VideoInfo, PutError> {
        let mut upload = self.open().await?;
        let mut parts = self.hash(upload.part_size).await?;
        let mut failures = 0;
        loop {
            match self.finish(upload.id, &parts).await {
                Err(PutError::Refused(refusal)) if refusal.status == StatusCode::NOT_FOUND => {
                    // The upload has expired. Its parts are still there for a new one.
                    self.client.pause(&mut failures, refusal.into()).await?;
                }
                result => return result,
            }
            upload = self.open().await?;
            if upload.part_size != parts.size {
                parts = self.hash(upload.part_size).await?;
            }
        }
    }

    async fn open(&self) -> Result<OpenedUpload, PutError> {
        let request_id = self.client.new_request_id();
        let opening = self.client.post("/v1/uploads", request_id, Bytes::new());
        opening.await?.accepted()
    }

    async fn hash(&self, size: u32) -> Result<Parts, PutError> {
        let count = self.source.count_parts(size)?;
        let mut hashes = Vec::with_capacity(count);
        for part in 0..count {
            hashes.push(self.source.hash(part, size).await?);
            self.client.progress(Progress::Read {
                parts: hashes.len(),
                of: count,
            });
        }
        Ok(Parts { size, hashes })
    }

    /// Asks to commit until the server has every part.
    async fn finish(&self, upload: UploadId, parts: &Parts) -> Result<VideoInfo, PutError> {
        let path = format!("/v1/uploads/{upload}/commit");
        let request_id = self.client.new_request_id();
        let commit = Bytes::from(serde_json::to_vec(&CommitUpload {
            title: self.title.clone(),
            name: self.name.clone(),
            media_type: self.media_type.to_owned(),
            parts: parts.hashes.clone(),
        })?);
        let mut failures = 0;
        loop {
            let committing = self
                .client
                .commit(&path, request_id, &self.key, commit.clone());
            let answer = committing.await?;
            if answer.status != StatusCode::CONFLICT {
                return answer.accepted();
            }
            let missing = parts.find(answer.json::<MissingParts>()?.missing);
            let new = missing
                .iter()
                .filter(|(_, hash)| !self.stored().contains(hash));
            let new = new.count();
            if new == 0 {
                let lost = RequestError::LostParts;
                self.client.pause(&mut failures, lost).await?;
            }
            let total = self.stored().len() + new;
            self.send(upload, parts.size, &missing, total).await?;
        }
    }

    async fn send(
        &self,
        upload: UploadId,
        part_size: u32,
        missing: &[(usize, ChunkId)],
        total: usize,
    ) -> Result<(), PutError> {
        let next = AtomicUsize::new(0);
        let sender = async || {
            while let Some(&(part, hash)) = missing.get(next.fetch_add(1, Ordering::Relaxed)) {
                let data = self.source.read(part, part_size).await?;
                let path = format!("/v1/uploads/{upload}/parts/{part}");
                let answer = self.client.put(&path, data).await?;
                if answer.accepted::<StoredPart>()?.hash != hash {
                    return Err(PutError::Changed);
                }
                self.note_stored(hash, total);
            }
            Ok(())
        };
        tokio::try_join!(sender(), sender(), sender(), sender())?;
        Ok(())
    }

    /// A part that is sent again is no progress. Otherwise a server that loses every part
    /// would keep this going forever.
    fn note_stored(&self, hash: ChunkId, total: usize) {
        let mut stored = self.stored();
        if stored.insert(hash) {
            let parts = stored.len();
            drop(stored);
            self.client.progress(Progress::Sent { parts, of: total });
        }
    }

    fn stored(&self) -> MutexGuard<'_, BTreeSet<ChunkId>> {
        self.stored.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Parts {
    /// Where each of these is in the file. A part that occurs twice is needed only once.
    fn find(&self, hashes: Vec<ChunkId>) -> Vec<(usize, ChunkId)> {
        let mut wanted = BTreeSet::from_iter(hashes);
        let numbered = self.hashes.iter().copied().enumerate();
        numbered.filter(|(_, hash)| wanted.remove(hash)).collect()
    }
}

fn media_type(path: &Path) -> &'static str {
    let extension = path.extension().and_then(OsStr::to_str).unwrap_or_default();
    match extension.to_ascii_lowercase().as_str() {
        "avi" => "video/x-msvideo",
        "m4v" => "video/x-m4v",
        "mkv" => "video/x-matroska",
        "mov" => "video/quicktime",
        "mp4" => "video/mp4",
        "mpeg" | "mpg" => "video/mpeg",
        "ogv" => "video/ogg",
        "ts" => "video/mp2t",
        "webm" => "video/webm",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_type_comes_from_the_extension() {
        for (path, expected) in [
            ("talk.mp4", "video/mp4"),
            ("/videos.webm/Talk.MOV", "video/quicktime"),
            ("talk.html", "application/octet-stream"),
            ("mp4", "application/octet-stream"),
        ] {
            assert_eq!(media_type(Path::new(path)), expected, "{path}");
        }
    }
}
