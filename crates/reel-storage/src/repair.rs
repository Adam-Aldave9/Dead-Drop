//! Gives this node the chunks that it should have and lacks: after another node is lost, after a
//! write that it missed, and when it is new.

use std::{collections::BTreeSet, error::Error, future::ready, sync::Arc, time::Duration};

use futures_util::{StreamExt, stream};
use reel_env::Env;
use reel_placement::rank;
use reel_rpc::{ClusterChunks, KnownMap};
use reel_types::{ChunkId, ClusterMap, LiveList, LiveLists, NodeId, StoreError};
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::{
    ChunkStore,
    decide::{Decision, Knowledge, LIMITS, List, decide},
};

const HOMES: usize = 3;
/// A round starts this often, and whenever the cluster map changes. One that has more to fetch
/// than fits into this time leaves the rest to the next, which looks at the newest list again.
const EVERY: Duration = Duration::from_secs(30);
/// How often a node asks that has just started and has no list yet.
const UNTIL_FIRST_LIST: Duration = Duration::from_secs(1);
const LIST_TIME: Duration = Duration::from_secs(10);
/// Each of them keeps its chunk in memory.
const FETCHES: usize = 4;

pub struct Repair {
    pub env: Env,
    pub node_id: NodeId,
    pub store: ChunkStore,
    pub live_lists: Arc<dyn LiveLists>,
    pub chunks: Arc<ClusterChunks>,
    pub map: Arc<KnownMap>,
}

/// The last list that this node got.
struct Known {
    list: LiveList,
    /// The list has every video that was committed before this.
    asked_at: Instant,
}

struct Round {
    map: Arc<ClusterMap>,
    ends_at: Instant,
}

enum Failure {
    NoSource,
    Disk(StoreError),
}

impl Repair {
    /// Runs one round after another. It keeps nothing on disk but whole chunks, so it can be
    /// dropped at any time.
    pub async fn keep_repairing(&self) -> ! {
        let mut known = None;
        loop {
            let started_at = self.env.clock.instant();
            self.refresh(&mut known).await;
            let round = Round {
                map: self.map.current(),
                ends_at: started_at + EVERY,
            };
            let next = if let Some(known) = &known {
                self.fetch_missing(known, &round).await;
                round.ends_at
            } else {
                started_at + UNTIL_FIRST_LIST
            };
            tokio::select! {
                () = self.env.clock.sleep(next - self.env.clock.instant()) => {}
                () = self.map.newer_than(round.map.epoch) => {}
            }
        }
    }

    /// Without a leader, the last list has to do.
    async fn refresh(&self, known: &mut Option<Known>) {
        let asked_at = self.env.clock.instant();
        let version = known.as_ref().map(|known| known.list.version());
        let asked = self.live_lists.live_list(version);
        match self.env.timeout(LIST_TIME, asked).await {
            Ok(Ok(Some(list))) => *known = Some(Known { list, asked_at }),
            Ok(Ok(None)) => {
                if let Some(known) = known {
                    known.asked_at = asked_at;
                }
            }
            Ok(Err(error)) => {
                let error = &error as &dyn Error;
                debug!(error, "cannot get the list of live chunks");
            }
            Err(error) => debug!(%error, "cannot get the list of live chunks"),
        }
    }

    async fn fetch_missing(&self, known: &Known, round: &Round) {
        let missing = self.missing(known, round).await;
        if missing.is_empty() {
            return;
        }
        let copies = self.chunks.copies(self.node_id, &missing).await;
        let (mut found, lost): (Vec<_>, Vec<_>) =
            copies.into_iter().partition(|(_, nodes)| !nodes.is_empty());
        found.sort_by_key(|(_, nodes)| nodes.len());
        info!(missing = missing.len(), "this node lacks chunks");
        if !lost.is_empty() {
            warn!(chunks = lost.len(), "no node that answers has these chunks");
        }

        let mut fetches = stream::iter(found)
            .take_while(|_| ready(self.goes_on(round)))
            .map(|(id, nodes)| self.fetch(id, nodes))
            .buffer_unordered(FETCHES);
        let mut fetched = 0_usize;
        while let Some(result) = fetches.next().await {
            match result {
                Ok(()) => fetched += 1,
                Err(Failure::NoSource) => {}
                // The next chunk would be sent for nothing as well.
                Err(Failure::Disk(error)) => {
                    let error = &error as &dyn Error;
                    warn!(error, "cannot store the chunks that this node lacks");
                    break;
                }
            }
        }
        info!(fetched, "fetched chunks for repair");
    }

    fn goes_on(&self, round: &Round) -> bool {
        self.env.clock.instant() < round.ends_at && self.map.current().epoch == round.map.epoch
    }

    /// The chunks that belong on this node and are not here.
    async fn missing(&self, known: &Known, round: &Round) -> Vec<ChunkId> {
        let list_age = self.env.clock.instant() - known.asked_at;
        let (node, store) = (self.node_id, self.store.clone());
        let (list, map) = (known.list.clone(), Arc::clone(&round.map));
        let comparing = self.env.blocking(move || {
            let is_missing = |id: &ChunkId| {
                if store.unused_for(*id).is_some() {
                    return false;
                }
                let mut homes = rank(*id, &map.nodes);
                homes.truncate(HOMES);
                let knowledge = Knowledge {
                    node,
                    epoch: map.epoch,
                    homes: &homes,
                    unused_for: None,
                    list: Some(List {
                        age: list_age,
                        live: true,
                    }),
                    answers: None,
                };
                decide(&knowledge, &LIMITS) == Decision::Fetch
            };
            list.chunks().filter(is_missing).collect()
        });
        comparing.await.unwrap_or_else(|error| {
            warn!(%error, "cannot compare the list of live chunks with the disk");
            Vec::new()
        })
    }

    async fn fetch(&self, id: ChunkId, nodes: BTreeSet<NodeId>) -> Result<(), Failure> {
        let fetched = self.chunks.fetch(id, &nodes).await;
        let data = fetched.map_err(|_| Failure::NoSource)?;
        self.store
            .put_fetched(id, data)
            .await
            .map_err(Failure::Disk)
    }
}
