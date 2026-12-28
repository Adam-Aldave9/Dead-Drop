//! The list of the chunks that videos and their renditions use. The leader builds it once after each
//! change to one of them.

use std::{
    collections::BTreeMap,
    sync::{Arc, MutexGuard, PoisonError},
};

use openraft::{ReadPolicy, async_runtime::WatchReceiver, errors::Fatal};
use video_types::{ChunkId, LiveList, LiveLists, LogPosition, Processing, Reply, VideoId};

#[cfg(feature = "sim")]
use super::mistake::{Mistake, published};
use super::{
    GroupMetadata, RaftMetadata, RaftMetadataError, RaftStorageError, RemoteGroup,
    metadata::ANSWER_TIME,
};
use crate::State;

impl RaftMetadata {
    /// A node may delete what is not on the list, so no video or result of a job that has committed or
    /// still can may be missing. This therefore does not rely on a lease.
    async fn live_list(
        &self,
        known: Option<LogPosition>,
    ) -> Result<Option<LiveList>, RaftMetadataError> {
        self.env.timeout(ANSWER_TIME, self.settle()).await??;
        let version = self.state.read(State::last_video_change);
        // Snapshots from before milestone 3 do not say when a video last changed. Until the next
        // change, two different lists could therefore have version 0.
        let is_exact = version > LogPosition::default();
        if is_exact && known == Some(version) {
            return Ok(None);
        }
        let ready = self.last_list().clone();
        if is_exact && ready.as_ref().map(LiveList::version) == Some(version) {
            return Ok(ready);
        }
        let (version, videos, made, hot) = self.state.read(|state| {
            let (version, hot) = (state.last_video_change(), state.hot_processing());
            (version, state.videos(), state.all_processing(), hot)
        });
        #[cfg(feature = "sim")]
        let mistake = self.state.disk.mistake;
        let building = self.env.blocking(move || {
            let originals = videos.iter().flat_map(|video| video.original.chunks());
            #[cfg(feature = "sim")]
            if mistake == Some(Mistake::ListOnlyPublished) {
                let made = made.iter().flat_map(|processing| published(processing));
                return LiveList::new(version, originals.copied().chain(made).collect())
                    .with_hot(chunks_of(hot));
            }
            let made = made.iter().flat_map(|processing| processing.chunks());
            LiveList::new(version, originals.copied().chain(made).collect())
                .with_hot(chunks_of(hot))
        });
        let list = building.await.map_err(RaftStorageError::from)?;
        *self.last_list() = Some(list.clone());
        Ok(Some(list))
    }

    /// Waits for every entry that this leader has written down, too. If the others were away for a
    /// day, such an entry can still commit, and the upload has not expired at the time it carries.
    async fn settle(&self) -> Result<(), RaftMetadataError> {
        self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await?;
        #[cfg(feature = "sim")]
        if self.state.disk.mistake == Some(Mistake::ListTooEarly) {
            return Ok(());
        }
        let last = self.raft.metrics().borrow_watched().last_log_index;
        let applied = self.raft.wait(None);
        let applied = applied.applied_index_at_least(last, "the list has every video");
        // Without a time limit, this only fails if Raft stops.
        applied.await.map_err(|_| Fatal::Stopped)?;
        Ok(())
    }

    fn last_list(&self) -> MutexGuard<'_, Option<LiveList>> {
        self.last_list
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Without the originals, which nobody streams once there is a rendition.
fn chunks_of(
    videos: BTreeMap<VideoId, Option<Arc<Processing>>>,
) -> BTreeMap<VideoId, Vec<ChunkId>> {
    let videos = videos.into_iter();
    videos
        .map(|(id, made)| {
            let chunks = made.iter().flat_map(|made| made.chunks());
            (id, chunks.collect())
        })
        .collect()
}

impl LiveLists for RaftMetadata {
    fn live_list(&self, known: Option<LogPosition>) -> Reply<'_, Option<LiveList>> {
        Box::pin(async move { Ok(self.live_list(known).await?) })
    }
}

impl LiveLists for GroupMetadata {
    fn live_list(&self, known: Option<LogPosition>) -> Reply<'_, Option<LiveList>> {
        Box::pin(async move {
            let answer = self.local.live_list(known).await;
            self.or_ask_leader(answer, |leader| LiveLists::live_list(leader, known))
                .await
        })
    }
}

impl LiveLists for RemoteGroup {
    fn live_list(&self, known: Option<LogPosition>) -> Reply<'_, Option<LiveList>> {
        Box::pin(async move {
            let ask = |node| LiveLists::live_list(node, known);
            let (_, list) = self.ask(self.leader_first(), ask, |_| true).await?;
            Ok(list)
        })
    }
}
