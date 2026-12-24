use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use reel_types::ChunkId;

/// The chunks that are safely stored, and how many bytes they take.
pub(crate) struct Index {
    chunks: BTreeMap<ChunkId, Stored>,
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

    pub(crate) fn last_use(&self, id: ChunkId) -> Option<LastUse> {
        self.chunks.get(&id).map(|chunk| chunk.last_use)
    }

    pub(crate) fn age(&self, id: ChunkId, now: Instant) -> Option<Duration> {
        self.last_use(id).map(|last_use| last_use.age(now))
    }

    pub(crate) fn ages(&self, now: Instant) -> BTreeMap<ChunkId, Duration> {
        self.chunks
            .iter()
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

    pub(crate) fn remove(&mut self, id: ChunkId) {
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
