use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use bytes::Bytes;
use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::task::JoinSet;
use tracing::{debug, warn};
use video_env::Env;
use video_placement::rank;
use video_types::{
    ChunkCopy, ChunkId, Chunks, ClusterMap, Epoch, Homes, MAX_CHUNKS, NodeId, NodeState, Reply,
    StoreError,
};

use crate::{
    KnownMap, RemoteChunks,
    pace::Pace,
    read::{Candidate, Place, first_good_copy, line_up},
    write::Writes,
};

pub(crate) const HOMES: Homes = Homes::Three;
/// A chunk counts as stored once this many nodes have synced it.
pub(crate) const SAFE_COPIES: usize = 2;
/// Each one after the first uses a newer cluster map.
const ATTEMPTS: usize = 3;
/// Each of them keeps its chunk in memory.
const LATE_WRITES: usize = 16;
const TIME_TO_FINISH: Duration = Duration::from_secs(3);

/// The chunks of all nodes. It sends each chunk to its three homes at once, and answers when two
/// nodes have stored it. If a home does not answer, the next node in the ranking takes its place. The
/// third write goes on without the caller. A read needs only one good copy.
pub struct ClusterChunks {
    pub(crate) env: Env,
    map: Arc<KnownMap>,
    nodes: Mutex<Arc<Nodes>>,
    /// `None` after the shutdown.
    late_writes: Mutex<Option<JoinSet<()>>>,
    /// What this node fetches for repair.
    repairs: Pace,
}

/// One version of the cluster map, with a client for every node on it.
#[derive(Default)]
pub(crate) struct Nodes {
    pub(crate) map: Arc<ClusterMap>,
    clients: BTreeMap<NodeId, Arc<RemoteChunks>>,
}

/// Which chunks to ask each node about.
type Questions = BTreeMap<NodeId, (Arc<RemoteChunks>, Vec<ChunkId>)>;

/// Which homes of some chunks have said that they have them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HomeCopies {
    /// Of the map that names the homes. Under a newer one, these answers are worth nothing.
    pub epoch: Epoch,
    pub copies: BTreeMap<ChunkId, BTreeSet<NodeId>>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum TooFew {
    #[error("only {stored} of {nodes} nodes stored the chunk")]
    Copies { stored: usize, nodes: usize },
    #[error("only {answers} nodes could say whether they have chunk {chunk}")]
    Answers { chunk: ChunkId, answers: usize },
    #[error("chunk {0} may be on nodes that are only on a newer cluster map")]
    Homes(ChunkId),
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
        let mut answers: FuturesUnordered<_> =
            others
                .map(|(node, client)| async move {
                    (*node, stored_on(*node, client, None, chunks).await)
                })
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

    /// Asks every home of these chunks whether it has them, for a node that is no longer one. A home
    /// with another map than this node says nothing.
    pub async fn copies_on_homes(
        &self,
        chunks: Vec<(ChunkId, Homes)>,
    ) -> Result<HomeCopies, StoreError> {
        let nodes = self.nodes();
        let epoch = nodes.map.epoch;
        let mut copies: BTreeMap<_, BTreeSet<_>> = chunks
            .iter()
            .map(|(id, _)| (*id, BTreeSet::new()))
            .collect();
        let questions = self.questions(&nodes, Place::Home, chunks).await?;
        let mut answers: FuturesUnordered<_> = questions
            .into_iter()
            .map(|(node, (client, asked))| async move {
                (node, stored_on(node, &client, Some(epoch), &asked).await)
            })
            .collect();
        while let Some((node, stored)) = answers.next().await {
            for id in stored {
                copies.entry(id).or_default().insert(node);
            }
        }
        Ok(HomeCopies { epoch, copies })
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
            let is_doubtful = nodes.is_down(*node)
                || suspects.contains(node)
                || client.failed_read.is_recent(now);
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
                        client.failed_read.note(self.env.clock.instant());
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

    pub(crate) fn is_outdated(&self, nodes: &Nodes) -> bool {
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

    /// Such a node comes last when a chunk is written, and nobody waits for what it says about one.
    pub(crate) fn is_unlikely_to_store(&self, node: NodeId, client: &RemoteChunks) -> bool {
        let now = self.env.clock.instant();
        self.map.suspects().contains(&node) || client.failed_write.is_recent(now)
    }

    async fn put_on(&self, nodes: &Nodes, id: ChunkId, data: Bytes) -> Result<(), StoreError> {
        let (mut line, last): (Vec<_>, Vec<_>) = nodes
            .ranked(id)
            .map(|(node, client)| (node, Arc::clone(client)))
            .partition(|(node, client)| !self.is_unlikely_to_store(*node, client));
        line.extend(last);
        let (env, map) = (self.env.clone(), Arc::clone(&self.map));
        let mut writes = Writes::start(env, map, nodes.map.epoch, (id, data), line.into());
        writes.until_stored(SAFE_COPIES).await?;
        let rest = async move {
            if let Err(error) = writes.until_stored(HOMES.count()).await {
                let error = &error as &dyn Error;
                debug!(chunk = %id, error, "a chunk has only two copies for now");
            }
        };
        if let Some(rest) = self.start_late(rest) {
            rest.await;
        }
        Ok(())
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

    pub(crate) async fn questions(
        &self,
        nodes: &Arc<Nodes>,
        place: Place,
        chunks: Vec<(ChunkId, Homes)>,
    ) -> Result<Questions, StoreError> {
        let nodes = Arc::clone(nodes);
        let sorting = self
            .env
            .blocking(move || nodes.questions(place, &chunks))
            .await;
        sorting.map_err(|lost| StoreError::Failed(lost.into()))
    }

    /// If no node has a copy, one may have named a newer map. The chunk is then on nodes that this
    /// one has yet to hear of, so this returns only once it has that map.
    async fn get_from(
        &self,
        nodes: &Nodes,
        id: ChunkId,
        homes: Homes,
    ) -> Result<ChunkCopy, StoreError> {
        let found = self.find(nodes, id, homes).await;
        if found.is_err() && self.map.catch_up().await.is_err() {
            return Err(TooFew::Homes(id).into());
        }
        found
    }

    async fn find(
        &self,
        nodes: &Nodes,
        id: ChunkId,
        homes: Homes,
    ) -> Result<ChunkCopy, StoreError> {
        let (now, suspects) = (self.env.clock.instant(), self.map.suspects());
        let ranked = rank(id, &nodes.map.nodes).into_iter().enumerate();
        let ranked = ranked.map(|(rank, node)| (node, Place::of(rank, homes)));
        let candidates = ranked.chain(nodes.down()).filter_map(|(node, place)| {
            let client = &**nodes.clients.get(&node)?;
            Some(Candidate {
                node,
                client,
                place,
                is_doubtful: suspects.contains(&node) || client.failed_read.is_recent(now),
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

    fn get(&self, id: ChunkId, homes: Homes) -> Reply<'_, ChunkCopy> {
        Box::pin(self.with_nodes(move |nodes| {
            Box::pin(async move { self.get_from(&nodes, id, homes).await })
        }))
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        let ids: Arc<[ChunkId]> = ids.into();
        Box::pin(self.with_nodes(move |nodes| Box::pin(self.confirm_on(nodes, Arc::clone(&ids)))))
    }
}

impl Nodes {
    fn ranked(&self, chunk: ChunkId) -> impl Iterator<Item = (NodeId, &Arc<RemoteChunks>)> {
        let ranked = rank(chunk, &self.map.nodes).into_iter();
        ranked.filter_map(|node| Some((node, self.clients.get(&node)?)))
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

    /// What to ask those nodes that have this place in the ranking of a chunk.
    fn questions(&self, place: Place, chunks: &[(ChunkId, Homes)]) -> Questions {
        let mut questions = Questions::new();
        for (id, homes) in chunks {
            let ranked = rank(*id, &self.map.nodes).into_iter().enumerate();
            for (_, node) in ranked.filter(|(rank, _)| Place::of(*rank, *homes) == place) {
                if let Some(client) = self.clients.get(&node) {
                    let question = questions.entry(node);
                    let (_, asked) = question.or_insert_with(|| (Arc::clone(client), Vec::new()));
                    asked.push(*id);
                }
            }
        }
        questions
    }
}

/// Stops at the first question without an answer, because the node is most likely gone.
async fn stored_on(
    node: NodeId,
    client: &RemoteChunks,
    epoch: Option<Epoch>,
    chunks: &[ChunkId],
) -> Vec<ChunkId> {
    let mut stored = Vec::new();
    for asked in chunks.chunks(MAX_CHUNKS) {
        match client.have_at(epoch, asked).await {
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
