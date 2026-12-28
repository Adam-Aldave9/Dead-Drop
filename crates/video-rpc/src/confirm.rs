//! Finds out which chunks are safely stored, while some of the nodes that may know do not answer.

use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    sync::Arc,
    time::Duration,
};

use futures_util::{StreamExt, stream::FuturesUnordered};
use tracing::warn;
use video_types::{ChunkId, StoreError};

use crate::{
    ClusterChunks,
    cluster_chunks::{HOMES, Nodes, SAFE_COPIES, TooFew},
    read::Place,
};

/// After this long, the nodes that have not answered are no longer waited for if the others can
/// settle the matter.
const PATIENCE: Duration = Duration::from_secs(1);

impl ClusterChunks {
    /// Two nodes must have a chunk for it to count as stored. The homes are asked first, and the
    /// others only about chunks that fewer than two homes have. Those can have a copy in place of a
    /// home that did not answer, or from when the cluster map was another.
    pub(crate) async fn confirm_on(
        &self,
        nodes: Arc<Nodes>,
        ids: Arc<[ChunkId]>,
    ) -> Result<Vec<Option<u32>>, StoreError> {
        let epoch = nodes.map.epoch;
        let mut found: BTreeMap<_, _> = ids.iter().map(|id| (*id, Copies::default())).collect();
        let mut answers = FuturesUnordered::new();
        // The questions that are worth waiting for.
        let mut awaited = BTreeSet::new();
        let mut places = [Place::Home, Place::Other].into_iter();
        loop {
            let open = found.iter().filter(|(_, copies)| copies.size().is_none());
            let open: Vec<_> = open.map(|(id, _)| (*id, HOMES)).collect();
            if open.is_empty() {
                break;
            }
            if awaited.is_empty() {
                if let Some(place) = places.next() {
                    for (node, (client, asked)) in self.questions(&nodes, place, open).await? {
                        if !self.is_unlikely_to_store(node, &client) {
                            awaited.insert((place, node));
                        }
                        answers.push(async move {
                            let answer = client.confirm_at(epoch, &asked).await;
                            (place, node, asked, answer)
                        });
                    }
                    continue;
                }
                if found.values().all(Copies::are_known) {
                    break;
                }
            }
            tokio::select! {
                biased;
                answer = answers.next() => {
                    let Some((place, node, asked, answer)) = answer else {
                        break;
                    };
                    awaited.remove(&(place, node));
                    match answer {
                        Ok(sizes) => {
                            for (id, size) in asked.into_iter().zip(sizes) {
                                found.entry(id).or_default().add(size);
                            }
                        }
                        Err(error) if self.is_outdated(&nodes) => return Err(error),
                        Err(error) => {
                            let error = &error as &dyn Error;
                            warn!(%node, error, "a node did not confirm its chunks");
                        }
                    }
                }
                () = self.env.clock.sleep(PATIENCE), if !awaited.is_empty() => awaited.clear(),
            }
        }
        ids.iter()
            .map(|id| found.entry(*id).or_default().verdict(*id))
            .collect()
    }
}

/// What the nodes said about one chunk.
#[derive(Default)]
struct Copies {
    answers: usize,
    sizes: Vec<u32>,
}

impl Copies {
    fn add(&mut self, size: Option<u32>) {
        self.answers += 1;
        self.sizes.extend(size);
    }

    /// Enough nodes must name the same size, because a damaged copy can have another one.
    fn size(&self) -> Option<u32> {
        let same = |size: &u32| self.sizes.iter().filter(|other| *other == size).count();
        let mut sizes = self.sizes.iter().copied();
        sizes.find(|size| same(size) >= SAFE_COPIES)
    }

    /// Enough nodes answered to store the chunk again if it is missing.
    fn are_known(&self) -> bool {
        self.size().is_some() || self.answers >= SAFE_COPIES
    }

    /// If too few nodes answered, the chunk may be safe all the same. The client should then ask
    /// again instead of sending it again.
    fn verdict(&self, chunk: ChunkId) -> Result<Option<u32>, StoreError> {
        let answers = self.answers;
        if self.are_known() {
            Ok(self.size())
        } else {
            Err(TooFew::Answers { chunk, answers }.into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn copies(answers: &[Option<u32>]) -> Copies {
        let mut copies = Copies::default();
        answers.iter().for_each(|size| copies.add(*size));
        copies
    }

    #[test]
    fn two_nodes_must_agree_on_the_size() {
        let chunk = ChunkId::of(b"chunk");
        for (answers, size) in [
            (&[Some(5), Some(5)][..], Some(5)),
            (&[Some(4), Some(5), Some(5)], Some(5)),
            (&[None, Some(5), Some(5)], Some(5)),
            (&[Some(4), Some(5)], None),
            (&[None, None, Some(5)], None),
            (&[None, None], None),
        ] {
            assert_eq!(copies(answers).verdict(chunk).unwrap(), size, "{answers:?}");
        }
        for answers in [&[][..], &[None], &[Some(5)]] {
            let verdict = copies(answers).verdict(chunk);
            assert!(
                matches!(verdict, Err(StoreError::Unavailable(_))),
                "{answers:?}"
            );
        }
    }
}
