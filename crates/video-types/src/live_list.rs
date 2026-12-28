use std::collections::BTreeMap;

use bytes::Bytes;

use crate::{ChunkId, Homes, LogPosition, VideoId};

/// Every chunk that a video or a rendition used at one point of the metadata log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveList {
    version: LogPosition,
    /// The chunk IDs one after another, in order and each only once. Clones share them.
    chunks: Bytes,
    /// The chunks of each hot video's renditions, in the same form.
    hot: BTreeMap<VideoId, Bytes>,
    /// All of these together. They have five homes.
    all_hot: Bytes,
}

const ID_SIZE: usize = 32;

impl LiveList {
    /// `version` is the position of the last change that the list includes.
    pub fn new(version: LogPosition, chunks: Vec<ChunkId>) -> Self {
        Self {
            version,
            chunks: join(chunks),
            hot: BTreeMap::new(),
            all_hot: Bytes::new(),
        }
    }

    /// Gives the chunks of these videos five homes, and all others three. The list must have them.
    #[must_use]
    pub fn with_hot(self, videos: BTreeMap<VideoId, Vec<ChunkId>>) -> Self {
        let videos = videos.into_iter();
        self.with_hot_bytes(videos.map(|(id, chunks)| (id, join(chunks))).collect())
    }

    /// Returns `None` if these are not the bytes of a list.
    pub fn from_bytes(
        version: LogPosition,
        chunks: Bytes,
        hot: BTreeMap<VideoId, Bytes>,
    ) -> Option<Self> {
        let is_list = hot.values().chain([&chunks]).all(|joined| {
            let (ids, rest) = joined.as_chunks::<ID_SIZE>();
            rest.is_empty() && ids.is_sorted_by(|one, next| one < next)
        });
        let list = Self {
            version,
            chunks,
            hot: BTreeMap::new(),
            all_hot: Bytes::new(),
        };
        is_list.then(|| list.with_hot_bytes(hot))
    }

    fn with_hot_bytes(self, hot: BTreeMap<VideoId, Bytes>) -> Self {
        let chunks = hot.values().flat_map(ids).copied();
        Self {
            all_hot: join(chunks.map(ChunkId::from_bytes).collect()),
            hot,
            ..self
        }
    }

    pub fn version(&self) -> LogPosition {
        self.version
    }

    pub fn as_bytes(&self) -> &Bytes {
        &self.chunks
    }

    pub fn hot_as_bytes(&self) -> &BTreeMap<VideoId, Bytes> {
        &self.hot
    }

    pub fn hot_videos(&self) -> impl Iterator<Item = VideoId> {
        self.hot.keys().copied()
    }

    /// Those of the hot videos that use the chunk.
    pub fn hot_videos_with(&self, chunk: ChunkId) -> impl Iterator<Item = VideoId> {
        let videos = self.hot.iter();
        videos.filter_map(move |(id, chunks)| has(chunks, chunk).then_some(*id))
    }

    pub fn chunks(&self) -> impl Iterator<Item = ChunkId> {
        ids(&self.chunks).iter().copied().map(ChunkId::from_bytes)
    }

    pub fn contains(&self, chunk: ChunkId) -> bool {
        has(&self.chunks, chunk)
    }

    /// How many homes the chunk has if it is on the list.
    pub fn homes(&self, chunk: ChunkId) -> Homes {
        if has(&self.all_hot, chunk) {
            Homes::Five
        } else {
            Homes::Three
        }
    }
}

fn join(mut chunks: Vec<ChunkId>) -> Bytes {
    chunks.sort_unstable();
    chunks.dedup();
    let mut joined = Vec::with_capacity(chunks.len().saturating_mul(ID_SIZE));
    for chunk in chunks {
        joined.extend_from_slice(chunk.as_bytes());
    }
    joined.into()
}

fn ids(joined: &Bytes) -> &[[u8; ID_SIZE]] {
    let (ids, _) = joined.as_chunks();
    ids
}

fn has(joined: &Bytes, chunk: ChunkId) -> bool {
    ids(joined).binary_search(chunk.as_bytes()).is_ok()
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
        let videos = [5, 6, 7].map(|byte| VideoId::from_bytes([byte; 16]));
        let [one, other, without_chunks] = videos;
        let list = list.with_hot(BTreeMap::from([
            (one, vec![sorted[2], sorted[1], sorted[2]]),
            (other, vec![sorted[2]]),
            (without_chunks, Vec::new()),
        ]));
        let homes = sorted.map(|id| list.homes(id));
        assert_eq!(homes, [Homes::Three, Homes::Five, Homes::Five]);
        assert!(list.hot_videos().eq(videos));
        let users = sorted.map(|id| list.hot_videos_with(id).collect::<Vec<_>>());
        assert_eq!(users, [vec![], vec![one], vec![one, other]]);
        let (chunks, hot) = (list.as_bytes().clone(), list.hot_as_bytes().clone());
        assert_eq!(LiveList::from_bytes(version, chunks, hot), Some(list));
        let empty = LiveList::new(version, Vec::new());
        assert!(!empty.contains(sorted[0]));
        let nothing = LiveList::from_bytes(version, Bytes::new(), BTreeMap::new());
        assert_eq!(nothing, Some(empty));
    }

    #[test]
    fn other_bytes_are_refused() {
        let ids =
            |bytes: &[u8]| Bytes::from(bytes.iter().flat_map(|b| [*b; 32]).collect::<Vec<_>>());
        for wrong in [ids(&[2, 1]), ids(&[1, 1]), ids(&[1, 2]).slice(..63)] {
            let read = |chunks, hot| LiveList::from_bytes(LogPosition::new(1), chunks, hot);
            assert_eq!(read(wrong.clone(), BTreeMap::new()), None);
            let hot = BTreeMap::from([(VideoId::from_bytes([5; 16]), wrong)]);
            assert_eq!(read(ids(&[1, 2]), hot), None);
        }
    }
}
