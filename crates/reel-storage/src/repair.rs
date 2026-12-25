//! Gives this node the chunks that it should have and lacks: after another node is lost, after a
//! write that it missed, and when it is new. Each round then deletes the copies that other nodes have
//! taken over, and those that no video uses any more.

use std::{collections::BTreeSet, error::Error, future::ready, sync::Arc, time::Duration};

use futures_util::{StreamExt, stream};
use reel_env::Env;
use reel_rpc::{ClusterChunks, KnownMap};
use reel_types::{ChunkId, Epoch, GarbageLimits, LiveLists, Missing, NodeId, StoreError};
use tokio::time::Instant;
use tracing::{debug, error, info, warn};

use crate::{ChunkStore, decide::Decision, known::Known, sweep::sweep};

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
    pub limits: GarbageLimits,
}

pub(crate) struct Round {
    epoch: Epoch,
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
        let (mut known, mut next_folder) = (None, 0);
        loop {
            let started_at = self.env.clock.instant();
            let started_in = self.map.current().epoch;
            self.refresh(&mut known, started_in).await;
            let lasts = if known.is_some() {
                EVERY
            } else {
                UNTIL_FIRST_LIST
            };
            let round = Round {
                epoch: self.map.current().epoch,
                ends_at: started_at + lasts,
            };
            if let Some(known) = &known {
                self.fetch_missing(known, &round).await;
                self.move_copies_away(known, &round).await;
                sweep(&self.env, &self.store, known, &mut next_folder).await;
            }
            // The map can have changed while this node asked for the list.
            let epoch = started_in;
            self.end_of(&Round { epoch, ..round }).await;
        }
    }

    pub(crate) async fn end_of(&self, round: &Round) {
        tokio::select! {
            () = self.env.clock.sleep(round.ends_at - self.env.clock.instant()) => {}
            () = self.map.newer_than(round.epoch) => {}
        }
    }

    /// Without a leader, the last list has to do.
    async fn refresh(&self, known: &mut Option<Known>, asked_in: Epoch) {
        let asked_at = self.env.clock.instant();
        let version = known.as_ref().map(|known| known.list.version());
        let asked = self.live_lists.live_list(version);
        match self.env.timeout(LIST_TIME, asked).await {
            Ok(Ok(Some(list))) => {
                *known = Some(Known {
                    node: self.node_id,
                    clock: Arc::clone(&self.env.clock),
                    limits: self.limits,
                    map: Arc::clone(&self.map),
                    list,
                    asked_at,
                    asked_in,
                    #[cfg(feature = "sim")]
                    mistake: self.store.mistake(),
                });
            }
            Ok(Ok(None)) => {
                if let Some(known) = known {
                    known.asked_at = asked_at;
                    known.asked_in = asked_in;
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
        let Some(missing) = self.missing(known).await else {
            return;
        };
        let mut left = Missing {
            copies: missing.len() as u64,
            lost: 0,
        };
        if missing.is_empty() {
            self.store.report_missing(left);
            return;
        }
        let copies = self.chunks.copies(self.node_id, &missing).await;
        let (mut found, lost): (Vec<_>, Vec<_>) =
            copies.into_iter().partition(|(_, nodes)| !nodes.is_empty());
        found.sort_by_key(|(_, nodes)| nodes.len());
        left.lost = lost.len() as u64;
        self.store.report_missing(left);
        info!(missing = missing.len(), "this node lacks chunks");
        if !lost.is_empty() {
            error!(chunks = lost.len(), "no node that answers has these chunks");
        }

        let mut fetches = stream::iter(found)
            .take_while(|_| ready(self.goes_on(round)))
            .map(|(id, nodes)| self.fetch(id, nodes))
            .buffer_unordered(FETCHES);
        let mut fetched = 0_usize;
        while let Some(result) = fetches.next().await {
            match result {
                Ok(()) => {
                    fetched += 1;
                    left.copies = left.copies.saturating_sub(1);
                    self.store.report_missing(left);
                }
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

    pub(crate) fn goes_on(&self, round: &Round) -> bool {
        self.env.clock.instant() < round.ends_at && self.map.current().epoch == round.epoch
    }

    /// The chunks that belong on this node and are not here, unless the comparison fails.
    async fn missing(&self, known: &Known) -> Option<Vec<ChunkId>> {
        let (store, known) = (self.store.clone(), known.clone());
        let comparing = self.env.blocking(move || {
            let is_missing = |id: &ChunkId| {
                store.unused_for(*id).is_none() && known.decide(*id, None, None) == Decision::Fetch
            };
            known.list.chunks().filter(is_missing).collect()
        });
        let compared = comparing.await.inspect_err(|error| {
            warn!(%error, "cannot compare the list of live chunks with the disk");
        });
        compared.ok()
    }

    async fn fetch(&self, id: ChunkId, nodes: BTreeSet<NodeId>) -> Result<(), Failure> {
        let fetched = self.chunks.fetch(id, &nodes).await;
        let data = fetched.map_err(|_| Failure::NoSource)?;
        self.store
            .put_fetched(id, data, self.limits.unused())
            .await
            .map_err(Failure::Disk)
    }
}
