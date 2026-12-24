//! The list of the chunks that videos use. The leader builds it once after each change to a video.

use std::sync::{MutexGuard, PoisonError};

use openraft::ReadPolicy;
use reel_types::{LiveList, LiveLists, LogPosition, Reply};

use super::{
    GroupMetadata, RaftMetadata, RaftMetadataError, RaftStorageError, RemoteGroup,
    metadata::ANSWER_TIME,
};
use crate::State;

impl RaftMetadata {
    /// Settles every earlier entry first, so that no committed video can be missing. A node may
    /// delete what is not on the list, so this does not rely on a lease.
    async fn live_list(
        &self,
        known: Option<LogPosition>,
    ) -> Result<Option<LiveList>, RaftMetadataError> {
        let confirmed = self.raft.ensure_linearizable(ReadPolicy::ReadIndex);
        self.env.timeout(ANSWER_TIME, confirmed).await??;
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
        let (version, videos) = self
            .state
            .read(|state| (state.last_video_change(), state.videos()));
        let building = self.env.blocking(move || {
            let chunks = videos.iter().flat_map(|video| video.original.chunks());
            LiveList::new(version, chunks.copied().collect())
        });
        let list = building.await.map_err(RaftStorageError::from)?;
        *self.last_list() = Some(list.clone());
        Ok(Some(list))
    }

    fn last_list(&self) -> MutexGuard<'_, Option<LiveList>> {
        self.last_list
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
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
