//! Whole nodes delete the chunks of deleted videos. Hours pass at once, with the real limits.

pub mod random;
mod scripted;

pub use random::MAIN_TEST;

use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    ops::Add,
    rc::Rc,
    time::Duration,
};

use video_meta::State;
use video_types::{ChunkId, LogPosition, NodeId};

use crate::nodes::Node;

pub const HOUR: Duration = Duration::from_hours(1);
/// To look takes longer than to simulate a step, and repair needs much longer than this to replace
/// a copy.
const STEPS_PER_LOOK: u64 = 10;

/// Follows how many nodes have each chunk, and which chunks a video uses.
pub struct Copies {
    chunks: Vec<ChunkId>,
    /// The good ones, as one bit for each of the chunks. A node that is down has what it had before.
    stored: BTreeMap<NodeId, u128>,
    /// The damaged ones in the same way. Until a node finds out, it counts them as stored.
    damaged: BTreeMap<NodeId, u128>,
    /// The good ones that their node can still sweep, even if a video uses the chunk by now.
    sweepable: BTreeMap<NodeId, u128>,
    /// When each chunk can last have lost one of its first two copies to a permanent fault. Gone once
    /// three nodes have the chunk to stay, or once nobody works on an upload that is older.
    weakened: BTreeMap<usize, Duration>,
    /// When each client began the upload that it is working on.
    uploads: Vec<Rc<Cell<Option<Duration>>>>,
    live: u128,
    /// The last change to the videos that any node knew of.
    version: LogPosition,
    steps: u64,
    fewest: Rc<Cell<u32>>,
    deleted: Rc<Cell<Deleted>>,
    /// Those of the hot videos.
    hot: u128,
    /// Those that were hot before.
    cooled: u128,
    /// Those of them that have lost a copy since then.
    shrunk: u128,
    /// The hot ones that five nodes have.
    complete: u128,
    extra: Rc<Cell<Extra>>,
}

/// The chunks that at least so many of these nodes have.
fn in_at_least(count: usize, stored: impl Iterator<Item = u128>) -> u128 {
    // Those that at least 0, 1, 2 and up to 5 of the nodes so far have.
    let mut on = [u128::MAX, 0, 0, 0, 0, 0];
    for stored in stored {
        for more in (1..on.len()).rev() {
            on[more] |= on[more - 1] & stored;
        }
    }
    on[count]
}

/// Those of every original, and of everything that was made of it.
pub fn live_chunks(state: &State) -> BTreeSet<ChunkId> {
    let videos = state.videos();
    let live = videos.iter().flat_map(|video| {
        let made = state.processing(video.id);
        let made = made.map(|made| made.chunks().collect::<Vec<_>>());
        let original = video.original.chunks().iter().copied();
        original.chain(made.unwrap_or_default())
    });
    live.collect()
}

/// Those that should have five copies.
pub fn hot_chunks(state: &State) -> BTreeSet<ChunkId> {
    let made = state.hot_processing().into_values().flatten();
    made.flat_map(|made| made.chunks().collect::<Vec<_>>())
        .collect()
}

/// What has happened to the extra copies of hot videos so far.
#[derive(Debug, Clone, Copy, Default)]
pub struct Extra {
    /// How often five nodes had a hot chunk that fewer had before.
    pub complete: u32,
    /// How many copies went after their video had cooled.
    pub deleted: u32,
    /// Those of them that went while another node was down or cut off.
    pub deleted_in_trouble: u32,
    /// How often a video became hot when only some of its extra copies were gone.
    pub hot_again: u32,
}

impl Extra {
    pub fn are_all_above(self, limit: u32) -> bool {
        let Self {
            complete,
            deleted,
            deleted_in_trouble,
            hot_again,
        } = self;
        let mut counts = [complete, deleted, deleted_in_trouble, hot_again].into_iter();
        counts.all(|count| count > limit)
    }
}

impl Add for Extra {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            complete: self.complete + other.complete,
            deleted: self.deleted + other.deleted,
            deleted_in_trouble: self.deleted_in_trouble + other.deleted_in_trouble,
            hot_again: self.hot_again + other.hot_again,
        }
    }
}

/// How many copies the nodes have deleted so far.
#[derive(Debug, Clone, Copy, Default)]
pub struct Deleted {
    /// Of chunks that no video used.
    pub unneeded: u32,
    /// Of chunks that other nodes had taken over.
    pub moved: u32,
}

impl Copies {
    pub fn of(chunks: BTreeSet<ChunkId>) -> Self {
        assert!(chunks.len() <= 128);
        Self {
            chunks: chunks.into_iter().collect(),
            stored: BTreeMap::new(),
            damaged: BTreeMap::new(),
            sweepable: BTreeMap::new(),
            weakened: BTreeMap::new(),
            uploads: Vec::new(),
            live: 0,
            version: LogPosition::default(),
            steps: 0,
            fewest: Rc::new(Cell::new(u32::MAX)),
            deleted: Rc::default(),
            hot: 0,
            cooled: 0,
            shrunk: 0,
            complete: 0,
            extra: Rc::default(),
        }
    }

    /// The fewest nodes that ever had a chunk that a video used at that moment.
    pub fn fewest(&self) -> Rc<Cell<u32>> {
        Rc::clone(&self.fewest)
    }

    pub fn deleted(&self) -> Rc<Cell<Deleted>> {
        Rc::clone(&self.deleted)
    }

    pub fn extra(&self) -> Rc<Cell<Extra>> {
        Rc::clone(&self.extra)
    }

    /// The client sets this while it uploads.
    pub fn uploading_since(&mut self) -> Rc<Cell<Option<Duration>>> {
        let since = Rc::default();
        self.uploads.push(Rc::clone(&since));
        since
    }

    /// Call this after every permanent fault.
    pub fn expect_a_loss(&mut self, now: Duration) {
        self.weakened = (0..self.chunks.len()).map(|chunk| (chunk, now)).collect();
    }

    /// Whether every chunk that a video uses or may soon use can lose a copy.
    pub fn are_whole(&self) -> bool {
        self.weakened.is_empty() && self.live & !self.safe_on_three() == 0
    }

    /// The chunks that a video uses and that have too few good copies: fewer than two, or none if
    /// the chunk is still weakened.
    pub fn lacking(&self) -> Vec<ChunkId> {
        let (on_one, on_two) = (self.on_nodes(1), self.on_nodes(2));
        let chunks = self.chunks.iter().enumerate();
        let lacking = chunks.filter(|(chunk, _)| {
            let enough = if self.weakened.contains_key(chunk) {
                on_one
            } else {
                on_two
            };
            (self.live & !enough) >> chunk & 1 == 1
        });
        lacking.map(|(_, id)| *id).collect()
    }

    /// The chunks that at least so many nodes have.
    fn on_nodes(&self, count: usize) -> u128 {
        in_at_least(count, self.stored.values().copied())
    }

    /// Rule 4 lets a node sweep an old copy of a chunk that was just uploaded again. The upload has
    /// not confirmed that copy, so it cannot stand in for one that is lost.
    fn safe_on_three(&self) -> u128 {
        let safe = self.stored.iter().map(|(node, stored)| {
            let sweepable = self.sweepable.get(node).copied();
            stored & !sweepable.unwrap_or_default()
        });
        in_at_least(3, safe)
    }

    /// Call this when a node loses its disk.
    pub fn lose(&mut self, node: NodeId) {
        self.stored.remove(&node);
        self.damaged.remove(&node);
        self.sweepable.remove(&node);
    }

    /// Call this after every step. `is_in_trouble` says whether a node is down or cut off.
    pub fn step(&mut self, now: Duration, nodes: &[Rc<Node>], is_in_trouble: bool) {
        self.steps += 1;
        if self.steps.is_multiple_of(STEPS_PER_LOOK) {
            let gone = self.count(now, nodes);
            self.count_extra(&gone, is_in_trouble);
        }
    }

    /// Call this before a node dies. Returns what each node has deleted.
    pub fn count(&mut self, now: Duration, nodes: &[Rc<Node>]) -> Vec<u128> {
        let mut all_gone = Vec::new();
        for node in nodes {
            // A node that starts asks for a new list before it sweeps.
            self.sweepable.remove(&node.id);
            if let Some(store) = node.store() {
                let damaged = node.damaged_chunks();
                let damaged = self.bits(|id| damaged.contains(id));
                let stored = self.bits(|id| store.unused_for(*id).is_some()) & !damaged;
                self.damaged.insert(node.id, damaged);
                let may_sweep = |id: &ChunkId| {
                    let unused_for = store.unused_for(*id);
                    unused_for.is_some_and(|unused_for| node.may_sweep(*id, unused_for))
                };
                self.sweepable.insert(node.id, self.bits(may_sweep));
                let before = self.stored.insert(node.id, stored);
                let gone = before.unwrap_or_default() & !(stored | damaged);
                let mut deleted = self.deleted.get();
                deleted.unneeded += (gone & !self.live).count_ones();
                deleted.moved += (gone & self.live).count_ones();
                self.deleted.set(deleted);
                all_gone.push(gone);
            }
        }
        for state in nodes.iter().filter_map(|node| node.state()) {
            if state.last_video_change() > self.version {
                self.version = state.last_video_change();
                let live = live_chunks(&state);
                self.live = self.bits(|id| live.contains(id));
                let hot = hot_chunks(&state);
                self.set_hot(self.bits(|id| hot.contains(id)));
            }
        }
        let (live, on_three) = (self.live, self.safe_on_three());
        let oldest_upload = self.uploads.iter().filter_map(|since| since.get()).min();
        self.weakened.retain(|chunk, at| {
            if live >> *chunk & 1 == 1 {
                on_three >> *chunk & 1 == 0
            } else {
                oldest_upload.is_some_and(|since| since <= *at)
            }
        });
        // An upload can rely on a copy that nobody has found to be damaged.
        let damaged = self.damaged.values().fold(0, |all, damaged| all | damaged);
        let damaged = (0..self.chunks.len()).filter(|chunk| damaged >> chunk & 1 == 1);
        self.weakened.extend(damaged.map(|chunk| (chunk, now)));
        let live = (0..self.chunks.len()).filter(|chunk| self.live >> chunk & 1 == 1);
        let copies = live.map(|chunk| {
            let nodes = self.stored.values();
            nodes.map(|stored| (stored >> chunk & 1) as u32).sum()
        });
        if let Some(fewest) = copies.min() {
            self.fewest.set(self.fewest.get().min(fewest));
        }
        all_gone
    }

    fn set_hot(&mut self, hot: u128) {
        let new = hot & !self.hot;
        if new & self.shrunk & self.on_nodes(4) != 0 {
            let mut extra = self.extra.get();
            extra.hot_again += 1;
            self.extra.set(extra);
        }
        self.cooled = (self.cooled | self.hot) & !hot;
        self.shrunk &= self.cooled;
        self.hot = hot;
    }

    fn count_extra(&mut self, gone: &[u128], is_in_trouble: bool) {
        let mut extra = self.extra.get();
        for gone in gone {
            let gone = gone & self.live & self.cooled;
            self.shrunk |= gone;
            extra.deleted += gone.count_ones();
            if is_in_trouble {
                extra.deleted_in_trouble += gone.count_ones();
            }
        }
        let complete = self.hot & self.on_nodes(5);
        extra.complete += (complete & !self.complete).count_ones();
        self.complete = complete;
        self.extra.set(extra);
    }

    fn bits(&self, is_set: impl Fn(&ChunkId) -> bool) -> u128 {
        let chunks = self.chunks.iter().enumerate();
        let set = chunks.filter(|(_, id)| is_set(id));
        set.fold(0, |bits, (chunk, _)| bits | 1 << chunk)
    }
}
