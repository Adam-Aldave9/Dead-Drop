//! What a node goes by when it decides about its chunks. Whatever fetches or deletes a chunk uses
//! the same list.

use std::{sync::Arc, time::Duration};

use reel_env::Clock;
use reel_placement::rank;
use reel_rpc::KnownMap;
use reel_types::{ChunkId, GarbageLimits, LiveList, NodeId};
use tokio::time::Instant;

use crate::decide::{Answers, Decision, Knowledge, List, decide};

const HOMES: usize = 3;

/// The last list of live chunks that this node got, and the rest that a decision needs. Clones
/// share the list.
#[derive(Clone)]
pub(crate) struct Known {
    pub(crate) node: NodeId,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) limits: GarbageLimits,
    pub(crate) map: Arc<KnownMap>,
    pub(crate) list: LiveList,
    /// The list has every video that was committed before this.
    pub(crate) asked_at: Instant,
}

impl Known {
    /// Goes by the age of the list and by the cluster map at this moment.
    pub(crate) fn decide(
        &self,
        chunk: ChunkId,
        unused_for: Option<Duration>,
        answers: Option<Answers<'_>>,
    ) -> Decision {
        let map = self.map.current();
        let mut homes = rank(chunk, &map.nodes);
        homes.truncate(HOMES);
        let knowledge = Knowledge {
            node: self.node,
            epoch: map.epoch,
            homes: &homes,
            unused_for,
            list: Some(List {
                age: self.clock.instant() - self.asked_at,
                live: self.list.contains(chunk),
            }),
            answers,
        };
        decide(&knowledge, &self.limits)
    }
}
