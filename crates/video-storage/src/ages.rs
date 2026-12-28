//! The file that carries the ages of all chunks over a clean stop.

use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
    time::Duration,
};

use tracing::warn;
use video_types::ChunkId;

use crate::DataDir;

pub(crate) fn save(data_dir: &DataDir, ages: BTreeMap<ChunkId, Duration>) -> io::Result<()> {
    let millis: BTreeMap<_, _> = ages
        .into_iter()
        .map(|(id, age)| (id, u64::try_from(age.as_millis()).unwrap_or(u64::MAX)))
        .collect();
    data_dir.replace(&data_dir.ages_path(), &serde_json::to_vec(&millis)?)?;
    data_dir.sync()
}

/// Reads the file and removes it for good. After the next upload its ages are wrong, so no later
/// start may find it, not even after a power cut.
pub(crate) fn take(data_dir: &DataDir) -> io::Result<BTreeMap<ChunkId, Duration>> {
    let path = data_dir.ages_path();
    let millis: BTreeMap<ChunkId, u64> = match data_dir.read(&path) {
        Ok(None) => BTreeMap::new(),
        Ok(Some(json)) => serde_json::from_slice(&json).unwrap_or_else(|error| {
            warn!(%error, "the saved chunk ages are not valid");
            BTreeMap::new()
        }),
        Err(error) => {
            warn!(%error, "cannot read the saved chunk ages");
            BTreeMap::new()
        }
    };
    match data_dir.env.disk.remove_file(&path) {
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        removed => removed?,
    }
    data_dir.sync()?;
    Ok(millis
        .into_iter()
        .map(|(id, age)| (id, Duration::from_millis(age)))
        .collect())
}
