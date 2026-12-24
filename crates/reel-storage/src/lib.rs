//! Chunk files on a node's disk, and the rules for when to fetch and delete them.

mod ages;
mod chunk_store;
mod data_dir;
mod decide;
mod index;
#[cfg(feature = "sim")]
mod mistake;
mod repair;

pub use chunk_store::ChunkStore;
pub use data_dir::{DataDir, OpenError};
pub use decide::{Answers, Decision, Knowledge, Limits, List, decide};
#[cfg(feature = "sim")]
pub use mistake::Mistake;
pub use repair::Repair;
