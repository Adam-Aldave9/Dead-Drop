use std::{
    collections::BTreeMap,
    ops::Bound,
    time::{Duration, Instant},
};

use video_types::ChunkId;

/// The chunks that are safely stored, and how many bytes they take.
pub(crate) struct Index {
    chunks: BTreeMap<ChunkId, Stored>,
    /// The last use of chunks whose copy was damaged. An upload may still rely on the one that
    /// takes its place.
    damaged: BTreeMap<ChunkId, LastUse>,
    stored: u64,
    writing: u64,
    capacity: u64,
}

struct Stored {
    size: u32,
    last_use: LastUse,
}

/// When an upload last used a chunk.
#[derive(Clone, Copy)]
pub(crate) struct LastUse {
    seen: Instant,
    /// How long ago the last use was at that moment. No `Instant` can stand for a time before the
    /// node started.
    age: Duration,
}

impl LastUse {
    pub(crate) fn at(now: Instant) -> Self {
        Self::before(now, Duration::ZERO)
    }

    pub(crate) fn before(now: Instant, age: Duration) -> Self {
        Self { seen: now, age }
    }

    fn age(self, now: Instant) -> Duration {
        self.age
            .saturating_add(now.saturating_duration_since(self.seen))
    }
}

impl Index {
    pub(crate) fn new(capacity: u64) -> Self {
        Self {
            chunks: BTreeMap::new(),
            damaged: BTreeMap::new(),
            stored: 0,
            writing: 0,
            capacity,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.chunks.len()
    }

    pub(crate) fn stored(&self) -> u64 {
        self.stored
    }

    pub(crate) fn size(&self, id: ChunkId) -> Option<u32> {
        self.chunks.get(&id).map(|chunk| chunk.size)
    }

    /// Also knows the last use of a chunk that is no longer stored because it was damaged.
    pub(crate) fn last_use(&self, id: ChunkId) -> Option<LastUse> {
        let stored = self.chunks.get(&id).map(|chunk| chunk.last_use);
        stored.or_else(|| self.damaged.get(&id).copied())
    }

    pub(crate) fn age(&self, id: ChunkId, now: Instant) -> Option<Duration> {
        self.chunks.get(&id).map(|chunk| chunk.last_use.age(now))
    }

    /// The first chunk after this one, or the first of all if this is the last.
    pub(crate) fn next_after(&self, id: ChunkId) -> Option<ChunkId> {
        let mut later = self.chunks.range((Bound::Excluded(id), Bound::Unbounded));
        let next = later.next().or_else(|| self.chunks.first_key_value());
        next.map(|(id, _)| *id)
    }

    pub(crate) fn ages(&self, now: Instant) -> BTreeMap<ChunkId, Duration> {
        self.chunks
            .iter()
            .map(|(&id, chunk)| (id, chunk.last_use.age(now)))
            .collect()
    }

    /// Those of the chunks whose hash starts with this byte.
    pub(crate) fn ages_in(&self, first_byte: u8, now: Instant) -> Vec<(ChunkId, Duration)> {
        let [mut first, mut last] = [[u8::MIN; 32], [u8::MAX; 32]];
        first[0] = first_byte;
        last[0] = first_byte;
        self.chunks
            .range(ChunkId::from_bytes(first)..=ChunkId::from_bytes(last))
            .map(|(&id, chunk)| (id, chunk.last_use.age(now)))
            .collect()
    }

    /// Returns the size of the chunk, or `None` if it is not stored.
    pub(crate) fn mark_used(&mut self, id: ChunkId, now: Instant) -> Option<u32> {
        self.chunks.get_mut(&id).map(|chunk| {
            chunk.last_use = LastUse::at(now);
            chunk.size
        })
    }

    pub(crate) fn insert(&mut self, id: ChunkId, size: u32, last_use: LastUse) {
        self.remove(id);
        self.chunks.insert(id, Stored { size, last_use });
        self.stored = self.stored.saturating_add(size.into());
    }

    /// The chunk is no longer stored, but keeps its last use. Returns whether it was stored.
    pub(crate) fn forget_damaged(&mut self, id: ChunkId) -> bool {
        let last_use = self.chunks.get(&id).map(|chunk| chunk.last_use);
        if let Some(last_use) = last_use {
            self.remove(id);
            self.damaged.insert(id, last_use);
        }
        last_use.is_some()
    }

    /// For a chunk that was damaged before this start.
    pub(crate) fn remember_damaged(&mut self, id: ChunkId, last_use: LastUse) {
        self.damaged.insert(id, last_use);
    }

    pub(crate) fn remove(&mut self, id: ChunkId) {
        self.damaged.remove(&id);
        if let Some(chunk) = self.chunks.remove(&id) {
            self.stored = self.stored.saturating_sub(chunk.size.into());
        }
    }

    /// Reserves room for a write, or returns `false` if there is none. A chunk that is
    /// already here needs no more room, because the new copy replaces the old one.
    pub(crate) fn begin_write(&mut self, id: ChunkId, size: u32) -> bool {
        let writing = self.writing.saturating_add(size.into());
        if !self.chunks.contains_key(&id) && self.stored.saturating_add(writing) > self.capacity {
            return false;
        }
        self.writing = writing;
        true
    }

    pub(crate) fn end_write(&mut self, size: u32) {
        self.writing = self.writing.saturating_sub(size.into());
    }
}
