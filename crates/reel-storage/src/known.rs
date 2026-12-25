//! What a node goes by when it decides about its chunks. Whatever fetches or deletes a chunk uses
//! the same list.

use std::{sync::Arc, time::Duration};

use reel_env::Clock;
use reel_placement::rank;
use reel_rpc::KnownMap;
use reel_types::{ChunkId, GarbageLimits, LiveList, NodeId};
use tokio::time::Instant;

use crate::decide::{Answers, Decide, Decision, Knowledge, List};

const HOMES: usize = 3;

/// The last list of live chunks that this node got, and the rest that a decision needs. Clones
/// share the list.
#[derive(Clone)]
pub(crate) struct Known {
    pub(crate) node: NodeId,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) limits: GarbageLimits,
    pub(crate) decide: Arc<Decide>,
    pub(crate) map: Arc<KnownMap>,
    pub(crate) list: LiveList,
    /// The list has every video that was committed before this.
    pub(crate) asked_at: Instant,
}

impl Known {
    /// Goes by the age of the list and by the cluster map at this moment. Any map will do to fetch a
    /// chunk. One that is here stays until the leader has confirmed the map, because this node may
    /// have acted on a newer one before it started.
    pub(crate) fn decide(
        &self,
        chunk: ChunkId,
        unused_for: Option<Duration>,
        answers: Option<Answers<'_>>,
    ) -> Decision {
        let map = match unused_for {
            None => self.map.current(),
            Some(_) => match self.map.confirmed() {
                Some(map) => map,
                None => return Decision::Keep,
            },
        };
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
        (self.decide)(&knowledge, &self.limits)
    }
}
