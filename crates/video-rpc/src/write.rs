//! Stores a chunk on enough nodes while some of them are slow, gone or full.

use std::{collections::VecDeque, error::Error, sync::Arc, time::Duration};

use bytes::Bytes;
use futures_util::{StreamExt, stream::FuturesUnordered};
use tracing::{debug, warn};
use video_env::{BoxFuture, Env};
use video_types::{ChunkId, Epoch, NodeId, StoreError};

use crate::{
    KnownMap, RemoteChunks,
    cluster_chunks::{HOMES, SAFE_COPIES, TooFew},
};

/// If nobody answers for this long, another node gets the chunk as well. The slow one may still
/// store it, which leaves an extra copy, so this is far more than a healthy node needs.
const PATIENCE: Duration = Duration::from_secs(1);

/// The writes of one chunk. The first nodes in the line get it at once. Each of the others takes
/// the place of one that fails or takes too long.
pub(crate) struct Writes {
    env: Env,
    map: Arc<KnownMap>,
    /// Of the map that the line comes from.
    epoch: Epoch,
    id: ChunkId,
    data: Bytes,
    line: VecDeque<(NodeId, Arc<RemoteChunks>)>,
    nodes: usize,
    running: FuturesUnordered<BoxFuture<'static, (NodeId, Result<(), StoreError>)>>,
    /// Those that no other node has replaced yet. The first has been asked for the longest time.
    hopeful: VecDeque<(NodeId, Arc<RemoteChunks>)>,
    stored: usize,
    failures: Vec<StoreError>,
}

impl Writes {
    pub(crate) fn start(
        env: Env,
        map: Arc<KnownMap>,
        epoch: Epoch,
        (id, data): (ChunkId, Bytes),
        line: VecDeque<(NodeId, Arc<RemoteChunks>)>,
    ) -> Self {
        let mut writes = Self {
            env,
            map,
            epoch,
            id,
            data,
            nodes: line.len(),
            line,
            running: FuturesUnordered::new(),
            hopeful: VecDeque::new(),
            stored: 0,
            failures: Vec::new(),
        };
        for _ in 0..HOMES.count() {
            writes.turn_to_next();
        }
        writes
    }

    fn turn_to_next(&mut self) {
        let Some((node, client)) = self.line.pop_front() else {
            return;
        };
        self.hopeful.push_back((node, Arc::clone(&client)));
        let (epoch, id, data) = (self.epoch, self.id, self.data.clone());
        self.running.push(Box::pin(async move {
            (node, client.put_at(epoch, id, data).await)
        }));
    }

    /// Goes on until this many nodes have stored the chunk. It fails once no node is left to ask,
    /// or the cluster map has changed.
    pub(crate) async fn until_stored(&mut self, copies: usize) -> Result<(), StoreError> {
        while self.stored < copies {
            tokio::select! {
                biased;
                written = self.running.next() => {
                    let Some((node, written)) = written else {
                        return Err(self.too_few_copies());
                    };
                    let place = self.hopeful.iter().position(|(hopeful, _)| *hopeful == node);
                    let hopeful = place.and_then(|place| self.hopeful.remove(place));
                    let error = match written {
                        Ok(()) => {
                            self.stored += 1;
                            continue;
                        }
                        Err(error) if self.map.current().epoch > self.epoch => return Err(error),
                        Err(error) => error,
                    };
                    let reason = &error as &dyn Error;
                    warn!(chunk = %self.id, %node, error = reason, "a node did not store a chunk");
                    self.failures.push(error);
                    if let Some((_, client)) = hopeful {
                        client.failed_write.note(self.env.clock.instant());
                        self.turn_to_next();
                    }
                }
                () = self.env.clock.sleep(PATIENCE), if !self.line.is_empty() => {
                    if let Some((node, client)) = self.hopeful.pop_front() {
                        debug!(chunk = %self.id, %node, "a node is slow to store a chunk");
                        client.failed_write.note(self.env.clock.instant());
                    }
                    self.turn_to_next();
                }
            }
        }
        Ok(())
    }

    /// A full node stays full, so it only helps to try again if the others could make up for it.
    fn too_few_copies(&mut self) -> StoreError {
        too_few_copies(self.stored, self.nodes, std::mem::take(&mut self.failures))
    }
}

fn too_few_copies(stored: usize, nodes: usize, failures: Vec<StoreError>) -> StoreError {
    let is_final =
        |error: &StoreError| matches!(error, StoreError::Full | StoreError::WrongHash(_));
    let refusals = failures.iter().filter(|error| is_final(error)).count();
    match failures.into_iter().find(is_final) {
        Some(refusal) if nodes - refusals < SAFE_COPIES => refusal,
        _ => TooFew::Copies { stored, nodes }.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_write_is_refused_only_if_trying_again_cannot_help() {
        let down = || StoreError::Unavailable("down".into());
        let full = || StoreError::Full;
        for (stored, nodes, failures, is_final) in [
            (1, 3, vec![full(), full()], true),
            (0, 3, vec![full(), down(), full()], true),
            (1, 3, vec![full(), down()], false),
            (1, 3, vec![down(), down()], false),
            (0, 3, vec![full(), down(), down()], false),
            (1, 5, vec![full(), full(), down(), down()], false),
            (1, 5, vec![full(), full(), full(), full()], true),
        ] {
            let error = too_few_copies(stored, nodes, failures);
            assert_eq!(matches!(error, StoreError::Full), is_final, "{error:?}");
            assert_eq!(matches!(error, StoreError::Unavailable(_)), !is_final);
        }
    }
}
