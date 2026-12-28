//! Chunk files on a node's disk, and the rules for when to fetch and delete them.

mod ages;
mod chunk_store;
mod data_dir;
mod decide;
mod disk_check;
mod index;
mod known;
mod lacking;
#[cfg(feature = "sim")]
mod mistake;
mod moves;
mod repair;
mod sweep;

pub use chunk_store::{ChunkStore, Deletion};
pub use data_dir::{DataDir, OpenError};
pub use decide::{Answers, Decision, Knowledge, List, decide};
pub use disk_check::DiskCheck;
#[cfg(feature = "sim")]
pub use mistake::Mistake;
pub use repair::Repair;
