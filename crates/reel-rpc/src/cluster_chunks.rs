use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use bytes::Bytes;
use futures_util::{StreamExt, stream::FuturesUnordered};
use reel_env::Env;
use reel_placement::rank;
use reel_types::{
    ChunkId, Chunks, ClusterMap, MAX_CHUNKS, NodeChunks, NodeId, NodeState, Reply, StoreError,
};
use tokio::task::JoinSet;
use tracing::{debug, warn};

use crate::{
    KnownMap, RemoteChunks,
    pace::Pace,
    read::{Candidate, Place, first_good_copy, line_up},
};

const HOMES: usize = 3;
/// A chunk counts as stored once this many of its homes have synced it.
const SAFE_COPIES: usize = 2;
/// Each one after the first uses a newer cluster map.
const ATTEMPTS: usize = 3;
/// Each of them keeps its chunk in memory.
const LATE_WRITES: usize = 16;
const TIME_TO_FINISH: Duration = Duration::from_secs(3);

/// The chunks of all nodes. It sends each chunk to its three homes at once, and answers when two
/// have stored it. The third write goes on without the caller. A read needs only one good copy.
pub struct ClusterChunks {
    env: Env,
    map: Arc<KnownMap>,
    nodes: Mutex<Arc<Nodes>>,
    /// `None` after the shutdown.
    late_writes: Mutex<Option<JoinSet<()>>>,
    /// What this node fetches for repair.
    repairs: Pace,
}

/// One version of the cluster map, with a client for every node on it.
#[derive(Default)]
struct Nodes {
    map: Arc<ClusterMap>,
    clients: BTreeMap<NodeId, Arc<RemoteChunks>>,
}

type Questions = BTreeMap<NodeId, (Arc<RemoteChunks>, Vec<ChunkId>)>;

#[derive(Debug, thiserror::Error)]
enum TooFew {
    #[error("only {stored} of {homes} homes stored the chunk")]
    Copies { stored: usize, homes: usize },
    #[error("only {answers} homes could say whether they have chunk {chunk}")]
    Answers { chunk: ChunkId, answers: usize },
}

impl From<TooFew> for StoreError {
    fn from(too_few: TooFew) -> Self {
        Self::Unavailable(too_few.into())
    }
}

impl ClusterChunks {
    pub fn new(env: Env, map: Arc<KnownMap>) -> Self {
        Self {
            repairs: Pace::new(env.clone()),
            env,
            map,
            nodes: Mutex::default(),
            late_writes: Mutex::new(Some(JoinSet::new())),
        }
    }

    /// Gives the writes that go on without a caller a moment to finish, and ends the others.
    pub async fn shutdown(&self) {
        let late_writes = self
            .late_writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(mut late_writes) = late_writes else {
            return;
        };
        let finishing = async { while late_writes.join_next().await.is_some() {} };
        if self.env.timeout(TIME_TO_FINISH, finishing).await.is_err() {
            warn!(writes = late_writes.len(), "ending unfinished writes");
            late_writes.shutdown().await;
        }
    }

    /// Which nodes besides this one have each chunk, as far as they answer. This also asks the
    /// nodes that are marked Down, because one of them can have the only copy.
    pub async fn copies(
        &self,
        this_node: NodeId,
        chunks: &[ChunkId],
    ) -> BTreeMap<ChunkId, BTreeSet<NodeId>> {
        let nodes = self.nodes();
        let others = nodes.clients.iter().filter(|(node, _)| **node != this_node);
        let mut answers: FuturesUnordered<_> = others
            .map(|(node, client)| async move { (*node, stored_on(*node, client, chunks).await) })
            .collect();
        let mut copies: BTreeMap<_, BTreeSet<_>> =
            chunks.iter().map(|id| (*id, BTreeSet::new())).collect();
        while let Some((node, stored)) = answers.next().await {
            for id in stored {
                copies.entry(id).or_default().insert(node);
            }
        }
        copies
    }

    /// Reads a chunk for repair from the first of these nodes that gives a good copy. It asks one
    /// after another, because nobody is waiting, and keeps to the limit for repair.
    pub async fn fetch(
        &self,
        id: ChunkId,
        sources: &BTreeSet<NodeId>,
    ) -> Result<Bytes, StoreError> {
        let nodes = self.nodes();
        let (now, suspects) = (self.env.clock.instant(), self.map.suspects());
        let mut line: Vec<_> = sources
            .iter()
            .filter_map(|node| Some((*node, nodes.clients.get(node)?)))
            .collect();
        line.sort_by_cached_key(|(node, client)| {
            let is_doubtful =
                nodes.is_down(*node) || suspects.contains(node) || client.has_failed_lately(now);
            let lot = u64::from_le_bytes(self.env.random_bytes());
            (is_doubtful, client.running_calls(), lot)
        });
        let mut failure = StoreError::NotFound(id);
        for (node, client) in line {
            match client.read_for_repair(id).await {
                Ok(data) => {
                    self.repairs.wait_for(data.len()).await;
                    return Ok(data);
                }
                Err(error) => {
                    let reason = &error as &dyn Error;
                    warn!(
                        chunk = %id, %node, error = reason,
                        "a node did not give a chunk for repair"
                    );
                    if !matches!(error, StoreError::NotFound(_)) {
                        client.note_failure(self.env.clock.instant());
                    }
                    failure = error;
                }
            }
        }
        Err(failure)
    }

    /// The nodes on the newest map.
    fn nodes(&self) -> Arc<Nodes> {
        let newest = self.map.current();
        let mut nodes = self.nodes.lock().unwrap_or_else(PoisonError::into_inner);
        if newest.epoch > nodes.map.epoch {
            *nodes = Arc::new(self.connect(newest, &nodes));
        }
        Arc::clone(&nodes)
    }

    /// Keeps the connections to nodes whose address is still the same.
    fn connect(&self, map: Arc<ClusterMap>, old: &Nodes) -> Nodes {
        let mut clients = BTreeMap::new();
        for (node_id, node) in &map.nodes {
            let before = old.map.nodes.get(node_id);
            let known = old
                .clients
                .get(node_id)
                .filter(|_| before.is_some_and(|before| before.address == node.address));
            let client = match known {
                Some(client) => Arc::clone(client),
                None => {
                    let map = Arc::clone(&self.map);
                    match RemoteChunks::new(self.env.clone(), &node.address, map) {
                        Ok(client) => Arc::new(client),
                        Err(error) => {
                            warn!(node = %node_id, %error, "cannot use a node on the cluster map");
                            continue;
                        }
                    }
                }
            };
            clients.insert(*node_id, client);
        }
        Nodes { map, clients }
    }

    fn is_outdated(&self, nodes: &Nodes) -> bool {
        self.map.current().epoch > nodes.map.epoch
    }

    /// If the work fails and the cluster map has changed since, tries it again with the new homes.
    async fn with_nodes<'a, T>(
        &self,
        work: impl Fn(Arc<Nodes>) -> Reply<'a, T>,
    ) -> Result<T, StoreError> {
        for _ in 1..ATTEMPTS {
            let nodes = self.nodes();
            let result = work(Arc::clone(&nodes)).await;
            if result.is_ok() || !self.is_outdated(&nodes) {
                return result;
            }
        }
        work(self.nodes()).await
    }

    async fn put_on(&self, nodes: &Nodes, id: ChunkId, data: Bytes) -> Result<(), StoreError> {
        let epoch = nodes.map.epoch;
        let mut writes: FuturesUnordered<_> = nodes
            .homes(id)
            .map(|(node, client)| {
                let (client, data) = (Arc::clone(client), data.clone());
                async move { (node, client.put_at(epoch, id, data).await) }
            })
            .collect();
        let homes = writes.len();
        let mut stored = 0;
        let mut failures = Vec::new();
        while let Some((node, written)) = writes.next().await {
            match written {
                Ok(()) => stored += 1,
                Err(error) if self.is_outdated(nodes) => return Err(error),
                Err(error) => {
                    note_missing_copy(id, node, &error);
                    failures.push(error);
                }
            }
            if stored == SAFE_COPIES {
                let rest = async move {
                    while let Some((node, written)) = writes.next().await {
                        if let Err(error) = written {
                            note_missing_copy(id, node, &error);
                        }
                    }
                };
                if let Some(rest) = self.start_late(rest) {
                    rest.await;
                }
                return Ok(());
            }
        }
        Err(too_few_copies(stored, homes, failures))
    }

    /// Lets the write go on without its caller. If too many already do, it returns the write, and
    /// the caller has to wait for it.
    fn start_late<W: Future<Output = ()> + Send + 'static>(&self, write: W) -> Option<W> {
        let mut late_writes = self
            .late_writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(running) = late_writes.as_mut() else {
            return Some(write);
        };
        while running.try_join_next().is_some() {}
        if running.len() >= LATE_WRITES {
            return Some(write);
        }
        running.spawn(write);
        None
    }

    /// Two homes must have a chunk for it to count as stored.
    async fn confirm_on(
        &self,
        nodes: Arc<Nodes>,
        ids: Arc<[ChunkId]>,
    ) -> Result<Vec<Option<u32>>, StoreError> {
        let epoch = nodes.map.epoch;
        let (homes_of, chunks) = (Arc::clone(&nodes), Arc::clone(&ids));
        let questions = self.env.blocking(move || homes_of.questions(&chunks)).await;
        let (questions, mut found) = questions.map_err(|lost| StoreError::Failed(lost.into()))?;

        let mut answers: FuturesUnordered<_> = questions
            .into_iter()
            .map(|(node, (client, asked))| async move {
                let answer = client.confirm_at(epoch, &asked).await;
                (node, asked, answer)
            })
            .collect();
        while let Some((node, asked, answer)) = answers.next().await {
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
            if found.values().all(|copies| copies.size().is_some()) {
                break;
            }
        }
        ids.iter()
            .map(|id| found.entry(*id).or_default().verdict(*id))
            .collect()
    }

    async fn get_from(&self, nodes: &Nodes, id: ChunkId) -> Result<Bytes, StoreError> {
        let (now, suspects) = (self.env.clock.instant(), self.map.suspects());
        let ranked = rank(id, &nodes.map.nodes).into_iter().enumerate();
        let ranked = ranked.map(|(rank, node)| {
            let is_home = rank < HOMES;
            (node, if is_home { Place::Home } else { Place::Other })
        });
        let candidates = ranked.chain(nodes.down()).filter_map(|(node, place)| {
            let client = &**nodes.clients.get(&node)?;
            Some(Candidate {
                node,
                client,
                place,
                is_doubtful: suspects.contains(&node) || client.has_failed_lately(now),
                running_calls: client.running_calls(),
            })
        });
        let mut line: Vec<_> = candidates.collect();
        if line.is_empty() {
            let (chunk, answers) = (id, 0);
            return Err(TooFew::Answers { chunk, answers }.into());
        }
        line_up(&mut line, || u64::from_le_bytes(self.env.random_bytes()));
        first_good_copy(&self.env, id, line).await
    }
}

impl Chunks for ClusterChunks {
    fn put(&self, id: ChunkId, data: Bytes) -> Reply<'_, ()> {
        Box::pin(self.with_nodes(move |nodes| {
            let data = data.clone();
            Box::pin(async move { self.put_on(&nodes, id, data).await })
        }))
    }

    fn get(&self, id: ChunkId) -> Reply<'_, Bytes> {
        Box::pin(
            self.with_nodes(move |nodes| Box::pin(async move { self.get_from(&nodes, id).await })),
        )
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        let ids: Arc<[ChunkId]> = ids.into();
        Box::pin(self.with_nodes(move |nodes| Box::pin(self.confirm_on(nodes, Arc::clone(&ids)))))
    }
}

impl Nodes {
    fn homes(&self, chunk: ChunkId) -> impl Iterator<Item = (NodeId, &Arc<RemoteChunks>)> {
        let homes = rank(chunk, &self.map.nodes).into_iter().take(HOMES);
        homes.filter_map(|node| Some((node, self.clients.get(&node)?)))
    }

    fn is_down(&self, node: NodeId) -> bool {
        let node = self.map.nodes.get(&node);
        node.is_some_and(|node| node.state == NodeState::Down)
    }

    fn down(&self) -> impl Iterator<Item = (NodeId, Place)> {
        let nodes = self.map.nodes.iter();
        nodes.filter_map(|(id, node)| match node.state {
            NodeState::Up => None,
            NodeState::Down => Some((*id, Place::Down)),
        })
    }

    /// Which chunks to ask each node about, and an empty record for each chunk.
    fn questions(&self, ids: &[ChunkId]) -> (Questions, BTreeMap<ChunkId, Copies>) {
        let found: BTreeMap<_, _> = ids.iter().map(|id| (*id, Copies::default())).collect();
        let mut questions = Questions::new();
        for id in found.keys() {
            for (node, client) in self.homes(*id) {
                let question = questions.entry(node);
                let (_, asked) = question.or_insert_with(|| (Arc::clone(client), Vec::new()));
                asked.push(*id);
            }
        }
        (questions, found)
    }
}

/// Stops at the first question without an answer, because the node is most likely gone.
async fn stored_on(node: NodeId, client: &RemoteChunks, chunks: &[ChunkId]) -> Vec<ChunkId> {
    let mut stored = Vec::new();
    for asked in chunks.chunks(MAX_CHUNKS) {
        match client.have(asked.to_vec()).await {
            Ok(answers) => {
                let answers = asked.iter().zip(answers);
                stored.extend(answers.filter(|(_, is_here)| *is_here).map(|(id, _)| *id));
            }
            Err(error) => {
                let error = &error as &dyn Error;
                debug!(%node, error, "a node did not say which chunks it has");
                break;
            }
        }
    }
    stored
}

/// What the homes of one chunk said about it.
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

    /// Enough homes must name the same size, because a damaged copy can have another one.
    fn size(&self) -> Option<u32> {
        let same = |size: &u32| self.sizes.iter().filter(|other| *other == size).count();
        let mut sizes = self.sizes.iter().copied();
        sizes.find(|size| same(size) >= SAFE_COPIES)
    }

    /// If too few homes answered, the chunk may be safe all the same. The client should then ask
    /// again instead of sending it again.
    fn verdict(&self, chunk: ChunkId) -> Result<Option<u32>, StoreError> {
        let answers = self.answers;
        match self.size() {
            None if answers < SAFE_COPIES => Err(TooFew::Answers { chunk, answers }.into()),
            size => Ok(size),
        }
    }
}

/// A full home stays full, so it only helps to try again if the others could make up for it.
fn too_few_copies(stored: usize, homes: usize, failures: Vec<StoreError>) -> StoreError {
    let is_final =
        |error: &StoreError| matches!(error, StoreError::Full | StoreError::WrongHash(_));
    let refusals = failures.iter().filter(|error| is_final(error)).count();
    match failures.into_iter().find(is_final) {
        Some(refusal) if homes - refusals < SAFE_COPIES => refusal,
        _ => TooFew::Copies { stored, homes }.into(),
    }
}

fn note_missing_copy(chunk: ChunkId, node: NodeId, error: &StoreError) {
    let error = error as &dyn Error;
    warn!(%chunk, %node, error, "a home did not store a chunk");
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
    fn two_homes_must_agree_on_the_size() {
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

    #[test]
    fn a_write_is_refused_only_if_trying_again_cannot_help() {
        let down = || StoreError::Unavailable("down".into());
        let full = || StoreError::Full;
        for (stored, failures, is_final) in [
            (1, vec![full(), full()], true),
            (0, vec![full(), down(), full()], true),
            (1, vec![full(), down()], false),
            (1, vec![down(), down()], false),
            (0, vec![full(), down(), down()], false),
        ] {
            let error = too_few_copies(stored, 3, failures);
            assert_eq!(matches!(error, StoreError::Full), is_final, "{error:?}");
            assert_eq!(matches!(error, StoreError::Unavailable(_)), !is_final);
        }
    }
}
