//! Deletes the chunks that no video uses any more.

use std::{error::Error, time::Duration};

use tracing::{info, warn};
use video_env::Env;
use video_types::{ChunkId, StoreError};

use crate::{ChunkStore, Deletion, decide::Decision, known::Known};

/// The next round goes on with the rest, so that repair never waits for long.
const LONGEST: Duration = Duration::from_secs(10);

/// Goes through all chunks of this node, from this folder on. It can be dropped at any time.
pub(crate) async fn sweep(env: &Env, store: &ChunkStore, known: &Known, next_folder: &mut u8) {
    match store.deletion() {
        Deletion::Off => return,
        Deletion::Report | Deletion::Delete => {}
    }
    let ends_at = env.clock.instant() + LONGEST;
    let (mut unneeded, mut failures) = (0_usize, 0_usize);
    let mut last_error = None;
    let goes_on = || env.clock.instant() < ends_at && known.is_from_this_epoch();
    for _ in 0..=u8::MAX {
        if !goes_on() {
            break;
        }
        let folder = *next_folder;
        *next_folder = folder.wrapping_add(1);
        for id in find_unneeded(env, store, known, folder).await {
            if !goes_on() {
                break;
            }
            match delete_unneeded(store, known, id).await {
                Ok(is_unneeded) => unneeded += usize::from(is_unneeded),
                Err(error) => {
                    failures += 1;
                    last_error = Some(error);
                }
            }
        }
    }
    if unneeded > 0 {
        match store.deletion() {
            Deletion::Off => {}
            Deletion::Report => info!(chunks = unneeded, "this node could delete unneeded chunks"),
            Deletion::Delete => info!(chunks = unneeded, "deleted unneeded chunks"),
        }
    }
    if let Some(error) = last_error {
        let error = &error as &dyn Error;
        warn!(chunks = failures, error, "cannot delete unneeded chunks");
    }
}

/// Only a first look, because an upload can use any of these chunks right after it.
async fn find_unneeded(env: &Env, store: &ChunkStore, known: &Known, folder: u8) -> Vec<ChunkId> {
    let (store, known) = (store.clone(), known.clone());
    let looking = env.blocking(move || {
        let chunks = store.ages_in(folder).into_iter();
        let unneeded = chunks.filter(|(id, unused_for)| {
            !known.list.contains(*id)
                && known.decide(*id, Some(*unused_for), None) == Decision::Delete
        });
        unneeded.map(|(id, _)| id).collect()
    });
    looking.await.unwrap_or_else(|error| {
        warn!(%error, "cannot compare the chunks on the disk with the list of live chunks");
        Vec::new()
    })
}

async fn delete_unneeded(
    store: &ChunkStore,
    known: &Known,
    id: ChunkId,
) -> Result<bool, StoreError> {
    #[cfg(feature = "sim")]
    if known.mistake == Some(crate::Mistake::SweepAfterOneLook) {
        return store.delete_if(id, |_| Decision::Delete).await;
    }
    let known = known.clone();
    let second_look = move |unused_for| {
        if known.is_from_this_epoch() {
            known.decide(id, unused_for, None)
        } else {
            Decision::Keep
        }
    };
    store.delete_if(id, second_look).await
}
