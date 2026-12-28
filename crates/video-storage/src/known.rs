//! What a node goes by when it decides about its chunks. Whatever fetches or deletes a chunk uses
//! the same list.

use std::{sync::Arc, time::Duration};

use tokio::time::Instant;
use video_env::Clock;
use video_placement::rank;
use video_rpc::KnownMap;
use video_types::{ChunkId, Epoch, GarbageLimits, Homes, LiveList, NodeId};

use crate::{
    decide::{Answers, Decision, Knowledge, List, decide},
    lacking::Need,
};

/// The last list of live chunks that this node got, and the rest that a decision needs. Clones
/// share the list.
#[derive(Clone)]
pub(crate) struct Known {
    pub(crate) node: NodeId,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) limits: GarbageLimits,
    pub(crate) map: Arc<KnownMap>,
    pub(crate) list: LiveList,
    /// The list has every video whose commit was proposed before this.
    pub(crate) asked_at: Instant,
    /// The epoch of this node when it asked.
    pub(crate) asked_in: Epoch,
    #[cfg(feature = "sim")]
    pub(crate) mistake: Option<crate::Mistake>,
}

impl Known {
    /// Whether the cluster map has not changed since this node asked for the list. While a machine
    /// sleeps, its timer stands still, so afterwards the list looks younger than it is. By then the
    /// others have marked the node Down, and it needs a newer map before it may say that it has a
    /// chunk. It never sweeps such a chunk by the old list.
    pub(crate) fn is_from_this_epoch(&self) -> bool {
        self.map.current().epoch == self.asked_in
    }

    /// Why this node is a home of the chunk, if it is one.
    pub(crate) fn need(&self, chunk: ChunkId) -> Need {
        let homes = rank(chunk, &self.map.current().nodes);
        let mut first = homes.iter().take(Homes::Three.count());
        if first.any(|home| *home == self.node) {
            Need::Always
        } else {
            Need::WhileHot
        }
    }

    /// Goes by the age of the list and by the cluster map at this moment. Any map will do to fetch a
    /// chunk, and a chunk that no video uses goes without a look at its homes. Any other copy stays
    /// until the leader has confirmed the map, because this node may have acted on a newer one before
    /// it started.
    pub(crate) fn decide(
        &self,
        chunk: ChunkId,
        unused_for: Option<Duration>,
        answers: Option<Answers<'_>>,
    ) -> Decision {
        let live = self.list.contains(chunk);
        let map = if live && unused_for.is_some() {
            match self.map.confirmed() {
                Some(map) => map,
                None => return Decision::Keep,
            }
        } else {
            self.map.current()
        };
        let mut homes = rank(chunk, &map.nodes);
        #[cfg(feature = "sim")]
        let mistake = self
            .mistake
            .map(|mistake| mistake.about(self.node, self.list.homes(chunk), &mut homes));
        homes.truncate(self.list.homes(chunk).count());
        let knowledge = Knowledge {
            node: self.node,
            epoch: map.epoch,
            homes: &homes,
            unused_for,
            list: Some(List {
                age: self.clock.instant() - self.asked_at,
                live,
            }),
            answers,
        };
        #[cfg(feature = "sim")]
        if let Some(mistake) = mistake {
            return mistake.decide(&knowledge, &self.limits);
        }
        decide(&knowledge, &self.limits)
    }
}
