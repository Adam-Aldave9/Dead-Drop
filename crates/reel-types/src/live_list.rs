use bytes::Bytes;

use crate::{ChunkId, LogPosition};

/// Every chunk that a video or a rendition used at one point of the metadata log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveList {
    version: LogPosition,
    /// The chunk IDs one after another, in order and each only once. Clones share them.
    chunks: Bytes,
}

const ID_SIZE: usize = 32;

impl LiveList {
    /// `version` is the position of the last change that the list includes.
    pub fn new(version: LogPosition, mut chunks: Vec<ChunkId>) -> Self {
        chunks.sort_unstable();
        chunks.dedup();
        let mut joined = Vec::with_capacity(chunks.len().saturating_mul(ID_SIZE));
        for chunk in chunks {
            joined.extend_from_slice(chunk.as_bytes());
        }
        Self {
            version,
            chunks: joined.into(),
        }
    }

    /// Returns `None` if these are not the bytes of a list.
    pub fn from_bytes(version: LogPosition, chunks: Bytes) -> Option<Self> {
        let (ids, rest) = chunks.as_chunks::<ID_SIZE>();
        let is_list = rest.is_empty() && ids.is_sorted_by(|one, next| one < next);
        is_list.then_some(Self { version, chunks })
    }

    pub fn version(&self) -> LogPosition {
        self.version
    }

    pub fn as_bytes(&self) -> &Bytes {
        &self.chunks
    }

    pub fn chunks(&self) -> impl Iterator<Item = ChunkId> {
        self.ids().iter().copied().map(ChunkId::from_bytes)
    }

    pub fn contains(&self, chunk: ChunkId) -> bool {
        self.ids().binary_search(chunk.as_bytes()).is_ok()
    }

    fn ids(&self) -> &[[u8; ID_SIZE]] {
        let (ids, _) = self.chunks.as_chunks();
        ids
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_names_each_chunk_once_and_survives_the_trip() {
        let version = LogPosition::new(7);
        let ids = [3, 1, 2, 3, 1].map(|byte| ChunkId::from_bytes([byte; 32]));
        let list = LiveList::new(version, ids.into());
        let sorted = [1, 2, 3].map(|byte| ChunkId::from_bytes([byte; 32]));
        assert_eq!(list.chunks().collect::<Vec<_>>(), sorted);
        let contained = (0..=4).filter(|byte| list.contains(ChunkId::from_bytes([*byte; 32])));
        assert_eq!(contained.collect::<Vec<_>>(), [1, 2, 3]);
        let copy = LiveList::from_bytes(version, list.as_bytes().clone());
        assert_eq!(copy, Some(list));
        let empty = LiveList::new(version, Vec::new());
        assert!(!empty.contains(sorted[0]));
        assert_eq!(LiveList::from_bytes(version, Bytes::new()), Some(empty));
    }

    #[test]
    fn other_bytes_are_refused() {
        let ids =
            |bytes: &[u8]| Bytes::from(bytes.iter().flat_map(|b| [*b; 32]).collect::<Vec<_>>());
        for wrong in [ids(&[2, 1]), ids(&[1, 1]), ids(&[1, 2]).slice(..63)] {
            assert_eq!(LiveList::from_bytes(LogPosition::new(1), wrong), None);
        }
    }
}
