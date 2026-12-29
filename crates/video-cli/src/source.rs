use std::{io::ErrorKind, path::PathBuf, sync::Arc};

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
            let file = disk.open(&path).map_err(PutError::Unreadable)?;
            let size = file.size().map_err(PutError::Unreadable)?;
            if size == 0 {
                check_empty(&*file)?;
            }
            Ok::<_, PutError>((file, size))
        });
        let (file, size) = opening.await??;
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

/// Pipes and devices also have a size of 0. Their bytes would be lost without an error.
fn check_empty(file: &dyn File) -> Result<(), PutError> {
    match file.read_at(0, &mut [0]) {
        Ok(()) => Err(PutError::NoSize),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(()),
        Err(error) => Err(PutError::Unreadable(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn open(path: &str) -> Result<Source, PutError> {
        Source::open(Env::real(), path.into()).await
    }

    #[tokio::test]
    async fn only_a_file_without_bytes_is_empty() {
        let empty = open("/dev/null").await.unwrap();
        assert_eq!(empty.count_parts(MAX_CHUNK_SIZE).unwrap(), 0);
        let endless = open("/dev/zero").await;
        assert!(matches!(endless, Err(PutError::NoSize)));
    }
}
