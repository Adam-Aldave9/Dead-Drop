//! Whole nodes delete the chunks of deleted videos. Hours pass at once, with the real limits.

mod random;
mod scripted;

pub use random::MAIN_TEST;

use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
    time::Duration,
};

use reel_types::{ChunkId, LogPosition, NodeId};

use crate::nodes::Node;

pub const HOUR: Duration = Duration::from_hours(1);
/// To look takes longer than to simulate a step, and repair needs much longer than this to replace
/// a copy.
const STEPS_PER_LOOK: u64 = 10;

/// Follows how many nodes have each chunk, and which chunks a video uses.
pub struct Copies {
    chunks: Vec<ChunkId>,
    /// One bit for each of the chunks. A node that is down has what it had before.
    stored: BTreeMap<NodeId, u64>,
    live: u64,
    /// The last change to the videos that any node knew of.
    version: LogPosition,
    steps: u64,
    fewest: Rc<Cell<u32>>,
    deleted: Rc<Cell<Deleted>>,
}

/// How many copies the nodes have deleted so far.
#[derive(Clone, Copy, Default)]
pub struct Deleted {
    /// Of chunks that no video used.
    pub unneeded: u32,
    /// Of chunks that other nodes had taken over.
    pub moved: u32,
}

impl Copies {
    pub fn of(chunks: BTreeSet<ChunkId>) -> Self {
        assert!(chunks.len() <= 64);
        Self {
            chunks: chunks.into_iter().collect(),
            stored: BTreeMap::new(),
            live: 0,
            version: LogPosition::default(),
            steps: 0,
            fewest: Rc::new(Cell::new(u32::MAX)),
            deleted: Rc::default(),
        }
    }

    /// The fewest nodes that ever had a chunk that a video used at that moment.
    pub fn fewest(&self) -> Rc<Cell<u32>> {
        Rc::clone(&self.fewest)
    }

    pub fn deleted(&self) -> Rc<Cell<Deleted>> {
        Rc::clone(&self.deleted)
    }

    /// Call this when a node loses its disk.
    pub fn lose(&mut self, node: NodeId) {
        self.stored.remove(&node);
    }

    /// Call this after every step.
    pub fn step(&mut self, nodes: &[Rc<Node>]) {
        self.steps += 1;
        if self.steps.is_multiple_of(STEPS_PER_LOOK) {
            self.count(nodes);
        }
    }

    /// Call this before a node dies.
    pub fn count(&mut self, nodes: &[Rc<Node>]) {
        for node in nodes {
            if let Some(store) = node.store() {
                let stored = self.bits(|id| store.unused_for(*id).is_some());
                let before = self.stored.insert(node.id, stored);
                let gone = before.unwrap_or_default() & !stored;
                let mut deleted = self.deleted.get();
                deleted.unneeded += (gone & !self.live).count_ones();
                deleted.moved += (gone & self.live).count_ones();
                self.deleted.set(deleted);
            }
        }
        for state in nodes.iter().filter_map(|node| node.state()) {
            if state.last_video_change() > self.version {
                self.version = state.last_video_change();
                let videos = state.videos();
                let live = videos.iter().flat_map(|video| video.original.chunks());
                let live: BTreeSet<_> = live.copied().collect();
                self.live = self.bits(|id| live.contains(id));
            }
        }
        let live = (0..self.chunks.len()).filter(|chunk| self.live >> chunk & 1 == 1);
        let copies = live.map(|chunk| {
            let nodes = self.stored.values();
            nodes.map(|stored| (stored >> chunk & 1) as u32).sum()
        });
        if let Some(fewest) = copies.min() {
            self.fewest.set(self.fewest.get().min(fewest));
        }
    }

    fn bits(&self, is_set: impl Fn(&ChunkId) -> bool) -> u64 {
        let chunks = self.chunks.iter().enumerate();
        let set = chunks.filter(|(_, id)| is_set(id));
        set.fold(0, |bits, (chunk, _)| bits | 1 << chunk)
    }
}
