//! Deletes this node's copies of chunks that belong on other nodes: after new nodes have joined,
//! after a lost one has returned, and where this node stood in for a home.

use std::error::Error;

use tracing::{info, warn};
use video_rpc::HomeCopies;
use video_types::ChunkId;

use crate::{
    Deletion, Repair,
    decide::{Answers, Decision},
    known::Known,
    repair::Round,
};

/// The homes are asked about so many chunks at once, and then these copies go before the next
/// question.
const BATCH: usize = 1_024;

impl Repair {
    /// Only copies that no upload has used for long enough can go, and only once every home has
    /// its own.
    pub(crate) async fn move_copies_away(&self, known: &Known, round: &Round) {
        let outcome = match self.store.deletion() {
            Deletion::Off => return,
            Deletion::Report => "other nodes have taken over chunks that could go here",
            Deletion::Delete => "deleted chunks that other nodes have taken over",
        };
        let mut gone = 0;
        for chunks in self.extra(known).await.chunks(BATCH) {
            if !self.goes_on(round) {
                break;
            }
            gone += self.ask_and_delete(known, round, chunks).await;
        }
        if gone > 0 {
            info!(chunks = gone, "{outcome}");
        }
    }

    /// The chunks that are here although this node is not one of their homes, and that are old
    /// enough to go.
    async fn extra(&self, known: &Known) -> Vec<ChunkId> {
        let (store, known) = (self.store.clone(), known.clone());
        let comparing = self.env.blocking(move || {
            let is_extra = |id: &ChunkId| {
                let unused_for = store.unused_for(*id);
                unused_for.is_some() && known.decide(*id, unused_for, None) != Decision::Keep
            };
            known.list.chunks().filter(is_extra).collect()
        });
        comparing.await.unwrap_or_else(|error| {
            warn!(%error, "cannot look for chunks that belong on other nodes");
            Vec::new()
        })
    }

    /// Returns how many of the chunks had to go.
    async fn ask_and_delete(&self, known: &Known, round: &Round, chunks: &[ChunkId]) -> usize {
        let asked_at = self.env.clock.instant();
        let asked = chunks.iter().map(|id| (*id, known.list.homes(*id)));
        let asked = asked.collect();
        let asked = tokio::select! {
            biased;
            asked = self.chunks.copies_on_homes(asked) => asked,
            // The answers would come too late, or for a map that is no longer the newest.
            () = self.end_of(round) => return 0,
        };
        let HomeCopies { epoch, copies } = match asked {
            Ok(answers) => answers,
            Err(error) => {
                let error = &error as &dyn Error;
                warn!(error, "cannot ask the homes of chunks for their copies");
                return 0;
            }
        };
        let mut gone = 0;
        for (id, yes) in copies {
            let known = known.clone();
            let decide = move |unused_for| {
                let answers = Answers {
                    epoch,
                    asked_ago: known.clock.instant() - asked_at,
                    yes: &yes,
                };
                known.decide(id, unused_for, Some(answers))
            };
            match self.store.delete_if(id, decide).await {
                Ok(had_to_go) => gone += usize::from(had_to_go),
                Err(error) => {
                    let error = &error as &dyn Error;
                    warn!(chunk = %id, error, "cannot delete a chunk that belongs on other nodes");
                    break;
                }
            }
        }
        gone
    }
}
