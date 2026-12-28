use std::{path::PathBuf, sync::Arc};

use bytes::Bytes;
use video_env::{Env, File};
use video_types::{ChunkId, MAX_CHUNK_SIZE, MAX_CHUNKS};

use crate::PutError;

/// The file to upload, which must not change on the way.
pub(crate) struct Source {
    env: Env,
    file: Arc<dyn File>,
    size: u64,
}

impl Source {
    pub(crate) async fn open(env: Env, path: PathBuf) -> Result<Self, PutError> {
        let disk = Arc::clone(&env.disk);
        let opening = env.blocking(move || {
            let file = disk.open(&path)?;
            let size = file.size()?;
            Ok((file, size))
        });
        let (file, size) = opening.await?.map_err(PutError::Unreadable)?;
        if size == 0 {
            return Err(PutError::Empty);
        }
        Ok(Self {
            env,
            file: file.into(),
            size,
        })
    }

    pub(crate) fn count_parts(&self, part_size: u32) -> Result<usize, PutError> {
        if !(1..=MAX_CHUNK_SIZE).contains(&part_size) {
            return Err(PutError::PartSize(part_size));
        }
        usize::try_from(self.size.div_ceil(u64::from(part_size)))
            .ok()
            .filter(|count| *count <= MAX_CHUNKS)
            .ok_or(PutError::TooLarge { part_size })
    }

    pub(crate) async fn read(&self, part: usize, part_size: u32) -> Result<Bytes, PutError> {
        let (file, size) = (Arc::clone(&self.file), self.size);
        let reading = self.env.blocking(move || {
            if file.size().map_err(PutError::Unreadable)? != size {
                return Err(PutError::Changed);
            }
            let offset = u64::from(part_size).saturating_mul(part as u64);
            let length = size.saturating_sub(offset).min(u64::from(part_size));
            let mut data = vec![0; length as usize];
            file.read_at(offset, &mut data)
                .map_err(PutError::Unreadable)?;
            Ok(data.into())
        });
        reading.await?
    }

    pub(crate) async fn hash(&self, part: usize, part_size: u32) -> Result<ChunkId, PutError> {
        let data = self.read(part, part_size).await?;
        Ok(self.env.blocking(move || ChunkId::of(&data)).await?)
    }
}
