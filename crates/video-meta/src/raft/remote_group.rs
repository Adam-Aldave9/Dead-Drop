use std::{
    collections::BTreeMap,
    error::Error,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use futures_util::{StreamExt, stream::FuturesUnordered};
use tracing::debug;
use video_env::Env;
use video_rpc::{AsOf, CheckIns, InvalidAddress, KnownMap, RemoteMetadata, RpcError};
use video_types::{
    Change, CheckIn, CheckInAnswer, Cluster, Counters, LogPosition, Metadata, News, Node, NodeId,
    NodeState, Outcome, Processing, Reply, RequestId, StoreError, Upload, UploadId, Video, VideoId,
    api::ClusterStatus,
};

use super::{
    attendance,
    check_in::{STATUS_TIME, Trouble, hear, next_round},
};

/// If a metadata node takes longer than this, the next one is asked as well.
const PATIENCE: Duration = Duration::from_millis(150);
/// After this long, what a node already knows has to do.
const TIME_TO_REFRESH: Duration = Duration::from_secs(1);
/// More than people watch at the same time. A video of 1 GiB takes about 8 KiB here, and the
/// segments of an hour take about 80 KiB.
const MOST_VIDEOS: usize = 1_000;

/// The metadata group as a node sees it that keeps no metadata itself.
///
/// Any metadata node can show it a video, but only the leader can say that something does not exist.
/// It keeps what it has read. Each check-in then tells it whether a video has changed since, and
/// that makes it read again.
pub struct RemoteGroup {
    env: Env,
    nodes: BTreeMap<NodeId, RemoteMetadata>,
    map: Arc<KnownMap>,
    known: Mutex<Known>,
}

#[derive(Default)]
struct Known {
    /// The last node that answered as the leader.
    leader: Option<NodeId>,
    /// What was read from an earlier position may be out of date.
    last_change: LogPosition,
    videos: Cache<Video>,
    processing: Cache<Processing>,
    list: Option<AsOf<Vec<Arc<Video>>>>,
}

/// What the leader did not find is kept as `None`. A metadata node that is behind could otherwise
/// bring it back.
type Cache<T> = BTreeMap<VideoId, AsOf<Option<Arc<T>>>>;

fn keep<T>(cache: &mut Cache<T>, id: VideoId, read: AsOf<Option<Arc<T>>>) {
    let newest = cache.get(&id).map(|known| known.position);
    if newest.is_some_and(|newest| newest > read.position) {
        return;
    }
    if newest.is_none() && cache.len() >= MOST_VIDEOS {
        let known = cache.iter();
        let oldest = known.min_by_key(|(_, read)| (read.value.is_some(), read.position));
        if let Some(oldest) = oldest.map(|(id, _)| *id) {
            cache.remove(&oldest);
        }
    }
    cache.insert(id, read);
}

impl Known {
    fn change_at(&mut self, position: LogPosition) {
        self.last_change = self.last_change.max(position);
    }
}

fn newest<T>(one: Option<AsOf<T>>, other: Option<AsOf<T>>) -> Option<AsOf<T>> {
    match (one, other) {
        (Some(one), Some(other)) if other.position > one.position => Some(other),
        (one, other) => one.or(other),
    }
}

impl RemoteGroup {
    /// Call this on a Tokio runtime. `nodes` has the gRPC address of every metadata node.
    pub fn new(
        env: Env,
        nodes: &BTreeMap<NodeId, String>,
        map: Arc<KnownMap>,
    ) -> Result<Self, InvalidAddress> {
        let nodes = nodes.iter();
        let nodes = nodes
            .map(|(id, address)| Ok((*id, RemoteMetadata::new(env.clone(), address)?)))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            env,
            nodes,
            map,
            known: Mutex::default(),
        })
    }

    /// Checks in with the leader once a second, which puts this node on the cluster map. It can be
    /// dropped at any time.
    pub async fn keep_checking_in(
        &self,
        node_id: NodeId,
        node: Node,
        counters: impl Fn() -> Counters,
    ) -> ! {
        let mut last_trouble = Trouble::default();
        loop {
            let check_in = CheckIn {
                node_id,
                node: node.clone(),
                epoch: self.map.current().epoch,
                time: self.env.clock.now(),
                counters: counters(),
            };
            let asked = async {
                let ask = |node| CheckIns::check_in(node, check_in.clone());
                let (leader, answer) = self.ask(self.leader_first(), ask, |_| true).await?;
                match &answer {
                    CheckInAnswer::Accepted(news) => self.note(leader, news),
                    CheckInAnswer::NumberTaken(_) => {}
                }
                Ok(answer)
            };
            last_trouble.note(hear(&self.env, asked, &self.map).await, &self.map);
            next_round(&self.env, &self.map).await;
        }
    }

    /// For a node that is only a gateway. It hears the same news, but never appears on the map.
    pub async fn keep_asking_for_news(&self) -> ! {
        let mut last_trouble = Trouble::default();
        loop {
            let epoch = self.map.current().epoch;
            let asked = async {
                let ask = |node| CheckIns::news(node, epoch);
                let (leader, news) = self.ask(self.leader_first(), ask, |_| true).await?;
                self.note(leader, &news);
                Ok(CheckInAnswer::Accepted(news))
            };
            last_trouble.note(hear(&self.env, asked, &self.map).await, &self.map);
            next_round(&self.env, &self.map).await;
        }
    }

    fn note(&self, leader: NodeId, news: &News) {
        let mut known = self.known();
        known.leader = Some(leader);
        known.change_at(news.last_video_change);
    }

    /// Asks one node after another until an answer will do. The next one is asked when an answer
    /// will not do, or when it takes too long. Asking for a change several times is safe, because
    /// every node gets the same request ID.
    pub(super) async fn ask<'a, T, E: Into<StoreError>, F: Future<Output = Result<T, E>>>(
        &'a self,
        line: Vec<NodeId>,
        ask: impl Fn(&'a RemoteMetadata) -> F,
        mut will_do: impl FnMut(&T) -> bool,
    ) -> Result<(NodeId, T), StoreError> {
        let mut line = line
            .into_iter()
            .filter_map(|id| Some((id, self.nodes.get(&id)?)))
            .peekable();
        let mut calls = FuturesUnordered::new();
        let mut failure = StoreError::Failed("there is no metadata node".into());
        loop {
            if let Some((id, node)) = line.next() {
                let asked = ask(node);
                calls.push(async move { (id, asked.await) });
            }
            tokio::select! {
                biased;
                answer = calls.next() => {
                    let Some((node, answer)) = answer else {
                        return Err(failure);
                    };
                    let error = match answer {
                        Ok(answer) if will_do(&answer) => return Ok((node, answer)),
                        Ok(_) => StoreError::Unavailable("the node is behind".into()),
                        Err(error) => error.into(),
                    };
                    let reason = &error as &dyn Error;
                    debug!(%node, error = reason, "a metadata node could not answer");
                    // This failure is worth another try, and any other is final.
                    if !matches!(failure, StoreError::Unavailable(_)) {
                        failure = error;
                    }
                }
                () = self.env.clock.sleep(PATIENCE), if line.peek().is_some() => {}
            }
        }
    }

    async fn propose(&self, id: RequestId, change: Change) -> Result<Outcome, StoreError> {
        let line = self.leader_first();
        let asked = self.ask(
            line,
            |node| node.propose_as_of(id, change.clone()),
            |_| true,
        );
        let (_, answer) = asked.await?;
        match answer.value {
            // Whoever changes a video here should see that at once.
            Outcome::VideoCommitted(_)
            | Outcome::VideoDeleted(_)
            | Outcome::NoSuchVideo
            | Outcome::ProcessingStarted => self.known().change_at(answer.position),
            Outcome::UploadOpened(_)
            | Outcome::NoSuchUpload
            | Outcome::ClusterMapUpdated(_)
            | Outcome::WrongEpoch(_)
            | Outcome::JobsRenewed
            | Outcome::LeaseGranted(_)
            | Outcome::LeaseRefused
            | Outcome::JobCompleted
            | Outcome::JobRequeued
            | Outcome::JobFailed
            | Outcome::LeaseOver
            | Outcome::OutputRefused
            | Outcome::HeatSet
            | Outcome::OutdatedWindow
            | Outcome::HotListFull
            | Outcome::WindowAhead
            | Outcome::EventsMarked => {}
        }
        Ok(answer.value)
    }

    async fn look_up<'a, T, F: Future<Output = Result<AsOf<Option<Arc<T>>>, RpcError>>>(
        &'a self,
        id: VideoId,
        cache: impl Fn(&mut Known) -> &mut Cache<T>,
        ask: impl Fn(&'a RemoteMetadata) -> F,
    ) -> Result<Option<Arc<T>>, StoreError> {
        let (mut needed, known) = {
            let mut known = self.known();
            (known.last_change, cache(&mut known).get(&id).cloned())
        };
        if let Some(AsOf { position, value }) = &known {
            if value.is_some() && *position >= needed {
                return Ok(value.clone());
            }
            needed = needed.max(*position);
        }
        match self.read(known, needed, ask).await {
            Ok(read) => {
                keep(cache(&mut self.known()), id, read.clone());
                Ok(read.value)
            }
            Err((error, old)) => match old.and_then(|old| old.value) {
                Some(old) => Ok(Some(old)),
                None => Err(error),
            },
        }
    }

    async fn videos(&self) -> Result<Vec<Arc<Video>>, StoreError> {
        let (needed, known) = {
            let known = self.known();
            (known.last_change, known.list.clone())
        };
        if let Some(known) = &known
            && known.position >= needed
        {
            return Ok(known.value.clone());
        }
        match self.read(known, needed, RemoteMetadata::videos_as_of).await {
            Ok(read) => {
                let mut known = self.known();
                known.list = newest(known.list.take(), Some(read.clone()));
                Ok(read.value)
            }
            Err((error, old)) => old.map(|old| old.value).ok_or(error),
        }
    }

    /// Asks any metadata nodes until one has applied what is `needed`. If none has, or none
    /// answers in time, this returns the newest that this node knows beside the error. Without a
    /// leader, that has to do.
    async fn read<'a, T: Clone, F: Future<Output = Result<AsOf<T>, RpcError>>>(
        &'a self,
        known: Option<AsOf<T>>,
        needed: LogPosition,
        ask: impl Fn(&'a RemoteMetadata) -> F,
    ) -> Result<AsOf<T>, (StoreError, Option<AsOf<T>>)> {
        let is_known = known.is_some();
        let mut old = known;
        let will_do = |read: &AsOf<T>| {
            let will_do = read.position >= needed;
            if !will_do {
                old = newest(old.take(), Some(read.clone()));
            }
            will_do
        };
        let asked = self.ask(self.any_first(), ask, will_do);
        let read = if is_known {
            let asked = self.env.timeout(TIME_TO_REFRESH, asked).await;
            asked.unwrap_or_else(|late| Err(StoreError::Unavailable(late.into())))
        } else {
            asked.await
        };
        read.map(|(_, read)| read).map_err(|error| (error, old))
    }

    /// For what only the leader can answer.
    pub(super) fn leader_first(&self) -> Vec<NodeId> {
        let leader = self.known().leader;
        self.line_up(|id| Some(id) != leader)
    }

    /// Spreads the reads over all nodes.
    fn any_first(&self) -> Vec<NodeId> {
        self.line_up(|_| false)
    }

    fn line_up(&self, is_later: impl Fn(NodeId) -> bool) -> Vec<NodeId> {
        let (suspects, map) = (self.map.suspects(), self.map.current());
        let is_silent = |id: &NodeId| {
            let state = map.nodes.get(id).map(|node| node.state);
            suspects.contains(id) || state == Some(NodeState::Down)
        };
        let mut nodes: Vec<_> = self.nodes.keys().copied().collect();
        nodes.sort_by_cached_key(|id| {
            let lot = u64::from_le_bytes(self.env.random_bytes());
            (is_silent(id), is_later(*id), lot)
        });
        nodes
    }

    fn known(&self) -> MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Metadata for RemoteGroup {
    fn propose(&self, request_id: RequestId, change: Change) -> Reply<'_, Outcome> {
        Box::pin(self.propose(request_id, change))
    }

    fn video(&self, id: VideoId) -> Reply<'_, Option<Arc<Video>>> {
        Box::pin(self.look_up(
            id,
            |known| &mut known.videos,
            move |node| node.video_as_of(id),
        ))
    }

    fn processing(&self, id: VideoId) -> Reply<'_, Option<Arc<Processing>>> {
        Box::pin(self.look_up(
            id,
            |known| &mut known.processing,
            move |node| node.processing_as_of(id),
        ))
    }

    fn videos(&self) -> Reply<'_, Vec<Arc<Video>>> {
        Box::pin(self.videos())
    }

    fn upload(&self, id: UploadId) -> Reply<'_, Option<Upload>> {
        Box::pin(async move {
            let ask = |node| Metadata::upload(node, id);
            let (_, upload) = self.ask(self.leader_first(), ask, |_| true).await?;
            Ok(upload)
        })
    }
}

impl Cluster for RemoteGroup {
    fn status(&self) -> Reply<'_, ClusterStatus> {
        Box::pin(async move {
            let asked = self.ask(self.leader_first(), CheckIns::status, |_| true);
            match self.env.timeout(STATUS_TIME, asked).await {
                Ok(Ok((_, status))) => return Ok(status),
                Ok(Err(error)) => debug!(error = &error as &dyn Error, "no leader answered"),
                Err(error) => debug!(%error, "the leader did not answer"),
            }
            Ok(attendance::without_leader(&self.map.current()))
        })
    }
}
