use std::ops::Range;

use serde::{Deserialize, Serialize};

use crate::{ChunkId, ObjectId};

pub const MAX_CHUNK_SIZE: u32 = 4 * 1024 * 1024;
pub const MAX_CHUNKS: usize = 16_384;

/// A file as an ordered list of chunks. Every chunk but the last is full.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Unchecked")]
pub struct Object {
    size: u64,
    chunk_size: u32,
    chunks: Vec<ChunkId>,
    /// Kept, because hashing a long list takes a while.
    #[serde(skip_serializing)]
    id: ObjectId,
}

impl AsRef<Object> for Object {
    fn as_ref(&self) -> &Object {
        self
    }
}

/// The part of one chunk that a byte range covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkSlice {
    pub chunk: ChunkId,
    pub range: Range<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidObject {
    #[error("an object cannot be empty")]
    Empty,
    #[error("a chunk size must be from 1 to {MAX_CHUNK_SIZE} bytes, not {0}")]
    ChunkSize(u32),
    #[error("an object has at most {MAX_CHUNKS} chunks, not {0}")]
    TooManyChunks(usize),
    #[error("{size} bytes in chunks of {chunk_size} do not make {chunks} chunks")]
    ChunkCount {
        size: u64,
        chunk_size: u32,
        chunks: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("bytes {start} to {end} are not inside an object of {size} bytes")]
pub struct OutOfBounds {
    start: u64,
    end: u64,
    size: u64,
}

impl Object {
    pub fn new(size: u64, chunk_size: u32, chunks: Vec<ChunkId>) -> Result<Self, InvalidObject> {
        if !(1..=MAX_CHUNK_SIZE).contains(&chunk_size) {
            return Err(InvalidObject::ChunkSize(chunk_size));
        }
        if chunks.len() > MAX_CHUNKS {
            return Err(InvalidObject::TooManyChunks(chunks.len()));
        }
        if size == 0 {
            return Err(InvalidObject::Empty);
        }
        if size.div_ceil(u64::from(chunk_size)) != chunks.len() as u64 {
            return Err(InvalidObject::ChunkCount {
                size,
                chunk_size,
                chunks: chunks.len(),
            });
        }
        let mut hasher = blake3::Hasher::new();
        for chunk in &chunks {
            hasher.update(chunk.as_bytes());
        }
        Ok(Self {
            size,
            chunk_size,
            chunks,
            id: ObjectId::from_bytes(hasher.finalize().into()),
        })
    }

    pub fn id(&self) -> ObjectId {
        self.id
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn chunk_size(&self) -> u32 {
        self.chunk_size
    }

    pub fn chunks(&self) -> &[ChunkId] {
        &self.chunks
    }

    /// The pieces of chunks that make up `bytes`, in order.
    pub fn slices(
        &self,
        bytes: Range<u64>,
    ) -> Result<impl Iterator<Item = ChunkSlice>, OutOfBounds> {
        let Range { start, end } = bytes;
        if start >= end || end > self.size {
            return Err(OutOfBounds {
                start,
                end,
                size: self.size,
            });
        }
        let chunk_size = u64::from(self.chunk_size);
        let first = start / chunk_size;
        let last = (end - 1) / chunk_size;
        let chunks = &self.chunks[first as usize..=last as usize];
        Ok((first..=last).zip(chunks).map(move |(index, &chunk)| {
            let offset = index * chunk_size;
            let within = |position: u64| position.saturating_sub(offset).min(chunk_size) as u32;
            ChunkSlice {
                chunk,
                range: within(start)..within(end),
            }
        }))
    }
}

#[derive(Deserialize)]
struct Unchecked {
    size: u64,
    chunk_size: u32,
    chunks: Vec<ChunkId>,
}

impl TryFrom<Unchecked> for Object {
    type Error = InvalidObject;

    fn try_from(object: Unchecked) -> Result<Self, Self::Error> {
        Self::new(object.size, object.chunk_size, object.chunks)
    }
}
