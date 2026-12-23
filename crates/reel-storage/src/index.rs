use std::collections::BTreeMap;

use reel_types::ChunkId;

/// The chunks that are safely stored, and how many bytes they take.
pub(crate) struct Index {
    sizes: BTreeMap<ChunkId, u32>,
    stored: u64,
    writing: u64,
    capacity: u64,
}

impl Index {
    pub(crate) fn new(capacity: u64) -> Self {
        Self {
            sizes: BTreeMap::new(),
            stored: 0,
            writing: 0,
            capacity,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.sizes.len()
    }

    pub(crate) fn stored(&self) -> u64 {
        self.stored
    }

    pub(crate) fn size(&self, id: ChunkId) -> Option<u32> {
        self.sizes.get(&id).copied()
    }

    pub(crate) fn insert(&mut self, id: ChunkId, size: u32) {
        self.remove(id);
        self.sizes.insert(id, size);
        self.stored = self.stored.saturating_add(size.into());
    }

    pub(crate) fn remove(&mut self, id: ChunkId) {
        if let Some(size) = self.sizes.remove(&id) {
            self.stored = self.stored.saturating_sub(size.into());
        }
    }

    /// Reserves room for a write, or returns `false` if there is none. A chunk that is
    /// already here needs no more room, because the new copy replaces the old one.
    pub(crate) fn begin_write(&mut self, id: ChunkId, size: u32) -> bool {
        let writing = self.writing.saturating_add(size.into());
        if !self.sizes.contains_key(&id) && self.stored.saturating_add(writing) > self.capacity {
            return false;
        }
        self.writing = writing;
        true
    }

    pub(crate) fn end_write(&mut self, size: u32) {
        self.writing = self.writing.saturating_sub(size.into());
    }
}
