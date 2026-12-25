use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    error::Error,
    future::pending,
    io::{self, ErrorKind},
    net::Ipv4Addr,
    path::{Path, PathBuf},
    pin::Pin,
    rc::Rc,
    sync::{
        Arc, Weak,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::{Stream, stream};
use reel_env::{
    Clock, Connection, Env, Listener,
    sim::{Fault as DiskFault, SimDisk},
};
use reel_meta::{
    GroupMetadata, Mistake, Profile, RaftMetadata, RaftSettings, RaftStorage, RemoteGroup,
    SilenceLimits, State,
};
use reel_rpc::{ClusterChunks, KnownMap, MetadataServices, Services};
use reel_sim::CrashKind;
use reel_storage::{ChunkStore, Deletion, DiskCheck, Repair};
use reel_types::{
    ChunkId, Chunks, Counters, FailureDomain, GarbageLimits, InstanceId, LiveLists, Metadata,
    Node as MapNode, NodeChunks, NodeId, NodeState, Reply, StoreError, Timestamp,
};
use tokio::{
    sync::{mpsc, oneshot},
    task::spawn_local,
    time::Instant,
};
use tracing::subscriber::{NoSubscriber, with_default};
use turmoil::Sim;

use crate::{
    faults::{Crash, Event, Fault},
    gateway::{Gateway, PART, Proposals, chunk_files, chunk_path, intact_chunks},
    sweep::Copies,
    uploads::FOREVER,
};

/// They keep the metadata.
pub const NODES: [NodeId; 3] = [NodeId::new(1), NodeId::new(2), NodeId::new(3)];
/// The last two only store chunks and serve clients.
pub const FIVE: [NodeId; 5] = [NODES[0], NODES[1], NODES[2], NodeId::new(4), NodeId::new(5)];

/// The last four join later.
pub const SEVEN: [NodeId; 7] = [
    FIVE[0],
    FIVE[1],
    FIVE[2],
    FIVE[3],
    FIVE[4],
    NodeId::new(6),
    NodeId::new(7),
];

const PORT: u16 = 9000;
/// Few enough for restarts and slow nodes to need them.
const SNAPSHOT_EVERY: u64 = 20;
const USUAL_DELAY: Duration = Duration::from_millis(20);
const QUESTIONS_AT_ONCE: usize = 16;
const CAPACITY: u64 = 1_000;
const POLL: Duration = Duration::from_millis(20);

/// The only chunk that the nodes have if they do not store any.
pub const CHUNK: &[u8] = b"chunk";

pub fn host(node: NodeId) -> String {
    format!("node-{node}")
}

pub fn address(node: NodeId) -> String {
    format!("{}:{PORT}", host(node))
}

/// Of the nodes that keep metadata.
pub fn addresses() -> BTreeMap<NodeId, String> {
    NODES.map(|node| (node, address(node))).into()
}

/// A clock that somebody can set wrong. Its timer stays right.
struct SettableClock {
    right: Arc<dyn Clock>,
    minutes_ahead: AtomicI64,
    /// How many milliseconds have passed at once so far.
    passed: AtomicU64,
    /// The same for the timer, which stands still while a machine sleeps.
    passed_by_timer: AtomicU64,
}

impl Clock for SettableClock {
    fn now(&self) -> Timestamp {
        let ahead = self.minutes_ahead.load(Ordering::Relaxed) * 60 * 1_000;
        let right = self.right.now().as_millis() + self.passed.load(Ordering::Relaxed);
        Timestamp::from_millis(right.checked_add_signed(ahead).unwrap())
    }

    fn instant(&self) -> Instant {
        let passed = self.passed_by_timer.load(Ordering::Relaxed);
        self.right.instant() + Duration::from_millis(passed)
    }
}

/// How the nodes delete chunks. By default, they delete nothing.
#[derive(Clone, Copy, Default)]
pub struct Sweeping {
    pub deletion: Deletion,
    pub limits: GarbageLimits,
    pub mistake: Option<reel_storage::Mistake>,
    /// One that the leader makes with the list.
    pub mistake_with_list: Option<Mistake>,
    /// How long a job of the chunk store or of the sweep may wait for a thread.
    pub longest_wait: Duration,
}

/// The metadata as the clients of a node see it.
pub trait Group: Metadata + reel_types::Cluster + LiveLists {}

impl<T: Metadata + reel_types::Cluster + LiveLists> Group for T {}

/// What a client can reach of a node that runs.
pub struct Running {
    pub instance_id: InstanceId,
    pub group: Arc<dyn Group>,
    /// `None` if the node keeps no metadata.
    pub raft: Option<Arc<RaftMetadata>>,
    pub map: Arc<KnownMap>,
    /// `None` if the node only keeps metadata.
    pub store: Option<ChunkStore>,
    /// The chunks of all nodes.
    pub chunks: Arc<ClusterChunks>,
}

impl Running {
    pub fn metadata(&self) -> &RaftMetadata {
        self.raft.as_ref().unwrap()
    }

    pub fn leads(&self) -> bool {
        self.raft.as_ref().is_some_and(|raft| raft.leads())
    }
}

type Question = Box<dyn FnOnce(Rc<Running>) -> Pin<Box<dyn Future<Output = ()>>>>;

pub struct Node {
    pub id: NodeId,
    host: String,
    env: Env,
    clock: Arc<SettableClock>,
    disk: SimDisk,
    silence: SilenceLimits,
    /// Which of its data directories the node uses. One that it has never used is empty, as after
    /// the loss of a disk, and an earlier one is as the node left it.
    data_disk: Cell<u32>,
    metadata: RefCell<Weak<RaftMetadata>>,
    mistake: Option<Mistake>,
    sweeping: Sweeping,
    /// `None` while the node is down, or if it only keeps metadata.
    store: RefCell<Option<ChunkStore>>,
    /// Without one, the node only keeps metadata.
    pub gateway: Option<Gateway>,
    down: Cell<Duration>,
    /// The time in which it checks all its chunks.
    check_period: Cell<Duration>,
    /// Bits that flip as soon as the node runs.
    damage: RefCell<Vec<u64>>,
    /// Closed while the node is down.
    questions: RefCell<Option<mpsc::Sender<Question>>>,
    after_disk_job: Cell<Option<Crash>>,
    disk_jobs_cut_short: Cell<usize>,
    failure: RefCell<Option<String>>,
}

impl Node {
    fn new(id: NodeId, seed: u64) -> Self {
        let disk = SimDisk::new();
        let mut env = Env::simulated(seed.rotate_left(32) ^ id.get(), disk.clone());
        let clock = Arc::new(SettableClock {
            right: Arc::clone(&env.clock),
            minutes_ahead: AtomicI64::default(),
            passed: AtomicU64::default(),
            passed_by_timer: AtomicU64::default(),
        });
        env.clock = Arc::clone(&clock) as Arc<_>;
        Self {
            id,
            host: host(id),
            env,
            clock,
            disk,
            silence: SilenceLimits::default(),
            data_disk: Cell::default(),
            metadata: RefCell::default(),
            mistake: None,
            // Nothing goes before a test lets a day pass.
            sweeping: Sweeping {
                deletion: Deletion::Delete,
                ..Sweeping::default()
            },
            store: RefCell::default(),
            gateway: None,
            down: Cell::default(),
            check_period: Cell::new(DiskCheck::WEEK),
            damage: RefCell::default(),
            questions: RefCell::default(),
            after_disk_job: Cell::default(),
            disk_jobs_cut_short: Cell::default(),
            failure: RefCell::default(),
        }
    }

    /// There is no answer if the node is down or dies first. A caller that stops waiting ends
    /// the work on the node as well, as a gateway does when its client hangs up.
    pub async fn ask<T: 'static>(
        &self,
        question: impl AsyncFnOnce(&Running) -> T + 'static,
    ) -> Option<T> {
        let (mut sender, answer) = oneshot::channel();
        let question: Question = Box::new(move |node| {
            Box::pin(async move {
                tokio::select! {
                    answer = question(&node) => drop(sender.send(answer)),
                    () = sender.closed() => {}
                }
            })
        });
        let questions = self.questions.borrow().clone()?;
        questions.send(question).await.ok()?;
        answer.await.ok()
    }

    pub fn set_clock(&self, hours_ahead: i64) {
        self.set_clock_to_the_minute(hours_ahead * 60);
    }

    pub fn set_clock_to_the_minute(&self, minutes_ahead: i64) {
        let ahead = &self.clock.minutes_ahead;
        ahead.store(minutes_ahead, Ordering::Relaxed);
    }

    /// So much time passes at once.
    pub fn pass_time(&self, time: Duration) {
        self.sleep(time);
        let time = time.as_millis() as u64;
        let passed = &self.clock.passed_by_timer;
        passed.fetch_add(time, Ordering::Relaxed);
    }

    /// The same, but the machine does not notice before it looks at its clock.
    pub fn sleep(&self, time: Duration) {
        let time = time.as_millis() as u64;
        self.clock.passed.fetch_add(time, Ordering::Relaxed);
    }

    pub fn store(&self) -> Option<ChunkStore> {
        self.store.borrow().clone()
    }

    /// `None` while the node is down, or if it keeps no metadata.
    pub fn state(&self) -> Option<State> {
        let metadata = self.metadata.borrow().upgrade()?;
        Some(metadata.state())
    }

    /// For the chunk store and the sweep.
    fn storage_env(&self) -> Env {
        let (env, longest_wait) = (self.env.clone(), self.sweeping.longest_wait);
        if longest_wait.is_zero() {
            env
        } else {
            env.with_busy_threads(longest_wait)
        }
    }

    pub fn disk_jobs_cut_short(&self) -> usize {
        self.disk_jobs_cut_short.get() + usize::from(self.disk.fault_reached())
    }

    /// The chunks whose files are good. `None` if the node is down.
    pub async fn intact_chunks(&self) -> Option<BTreeSet<ChunkId>> {
        let (env, data_dir) = (self.env.clone(), self.data_dir());
        let look = async move |_: &Running| intact_chunks(&env, &data_dir);
        self.ask(look).await?.ok()
    }

    /// The damaged files that the node has moved away from its current disk.
    pub async fn moved_files(&self) -> Option<usize> {
        let (env, bad) = (self.env.clone(), self.data_dir().join("bad"));
        let look = async move |_: &Running| env.disk.read_dir(&bad).map(|files| files.len());
        self.ask(look).await?.ok()
    }

    /// Flips a bit of this chunk.
    pub async fn damage(&self, chunk: ChunkId) {
        let (env, path) = (self.env.clone(), chunk_path(&self.data_dir(), chunk));
        let flip = async move |_: &Running| flip_a_bit(&env, &path, 77).unwrap();
        self.ask(flip).await.unwrap();
    }

    fn has_a_map(&self) -> bool {
        let metadata = self.metadata.borrow().upgrade();
        metadata.is_some_and(|metadata| !metadata.state().cluster_map().nodes.is_empty())
    }

    fn data_dir(&self) -> PathBuf {
        format!("/data-{}", self.data_disk.get()).into()
    }

    async fn live(&self) -> ! {
        if let Some(gateway) = &self.gateway {
            gateway.find_intact(&self.env, &self.data_dir());
        }
        self.env.clock.sleep(self.down.get()).await;
        let Err(error) = self.serve().await;
        if !self.disk.fault_reached() {
            let failure = format!("node {} stopped by itself: {error:?}", self.id);
            self.failure.replace(Some(failure));
        }
        pending().await
    }

    async fn serve(&self) -> Result<Infallible, Box<dyn Error>> {
        let data_dir = self.data_dir();
        match self.env.disk.create_dir(&data_dir) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            created => created?,
        }
        self.env.disk.sync_dir(Path::new("/"))?;
        let store = match self.gateway {
            Some(_) => {
                let deletion = self.sweeping.deletion;
                let store = Gateway::open_store(self.storage_env(), &data_dir, deletion).await?;
                Some(match self.sweeping.mistake {
                    Some(mistake) => store.with_mistake(mistake),
                    None => store,
                })
            }
            None => None,
        };
        self.store.replace(store.clone());
        let has_metadata = NODES.contains(&self.id);
        let metadata = if has_metadata {
            let metadata = Arc::new(self.open(data_dir.clone()).await?);
            self.metadata.replace(Arc::downgrade(&metadata));
            Some(metadata)
        } else {
            None
        };
        let listener = self
            .env
            .network
            .listen((Ipv4Addr::UNSPECIFIED, PORT).into());
        let map = Arc::new(KnownMap::new(self.env.clone()));
        let chunks = Arc::new(ClusterChunks::new(self.env.clone(), Arc::clone(&map)));
        let services = Services {
            chunks: match &store {
                Some(store) => Arc::new(store.clone()),
                None => Arc::new(OneChunk),
            },
            metadata: metadata.as_ref().map(MetadataServices::of),
            map: Arc::clone(&map),
        };
        tokio::spawn(reel_rpc::serve(
            accept(listener.await?),
            services,
            pending(),
        ));

        let own_store = store.clone();
        let counters = || Counters {
            chunks: self.id.get(),
            missing: own_store.as_ref().and_then(|own| own.counters().missing),
            ..Counters::default()
        };
        let Some(metadata) = metadata else {
            let group = RemoteGroup::new(self.env.clone(), &addresses(), Arc::clone(&map))?;
            let group = Arc::new(group);
            let storage = RaftStorage::open(self.env.clone(), data_dir).await?;
            let node = MapNode {
                instance_id: storage.instance_id,
                address: self.address(),
                capacity: CAPACITY,
                failure_domain: FailureDomain::new(&*self.host),
                state: NodeState::Up,
            };
            drop(storage);
            let running = Rc::new(Running {
                instance_id: node.instance_id,
                group: Arc::clone(&group) as Arc<_>,
                raft: None,
                map,
                store,
                chunks,
            });
            return tokio::select! {
                never = group.keep_checking_in(self.id, node, counters) => never,
                never = self.look_after_chunks(&running) => never,
                failed = self.answer(&running) => failed,
            };
        };
        let group = Arc::new(GroupMetadata::new(Arc::clone(&metadata))?);
        let running = Rc::new(Running {
            instance_id: metadata.instance_id(),
            group: Arc::clone(&group) as Arc<_>,
            raft: Some(Arc::clone(&metadata)),
            map: Arc::clone(&map),
            store,
            chunks,
        });
        let profile = Profile {
            address: self.address(),
            capacity: CAPACITY,
            failure_domain: FailureDomain::new(&*self.host),
        };
        let create_group = async {
            match metadata.create_group().await {
                Ok(()) => pending().await,
                Err(error) => error,
            }
        };
        tokio::select! {
            error = metadata.stopped() => Err(error.into()),
            error = create_group => Err(error.into()),
            never = metadata.watch_nodes() => never,
            never = metadata.replace_lost_disks() => never,
            never = group.keep_checking_in(profile, &map, counters) => never,
            never = self.look_after_chunks(&running) => never,
            failed = self.answer(&running) => failed,
        }
    }

    async fn look_after_chunks(&self, running: &Running) -> ! {
        let Some(store) = running.store.clone() else {
            pending().await
        };
        let disk_check = DiskCheck {
            env: self.env.clone(),
            store: store.clone(),
            period: self.check_period.get(),
        };
        let repair = Repair {
            env: self.storage_env(),
            node_id: self.id,
            store,
            live_lists: Arc::clone(&running.group) as Arc<_>,
            chunks: Arc::clone(&running.chunks),
            map: Arc::clone(&running.map),
            limits: self.sweeping.limits,
        };
        tokio::select! {
            never = repair.keep_repairing() => never,
            never = disk_check.keep_checking() => never,
            never = self.keep_damaging() => never,
        }
    }

    /// Only the node itself can reach its disk.
    async fn keep_damaging(&self) -> ! {
        loop {
            for chosen in self.damage.take() {
                // If this fails, the node is about to crash.
                let _ = self.damage_any(chosen);
            }
            self.env.clock.sleep(POLL).await;
        }
    }

    fn damage_any(&self, chosen: u64) -> io::Result<()> {
        let files = chunk_files(&self.env, &self.data_dir())?;
        let Some(file) = chosen.checked_rem(files.len() as u64) else {
            return Ok(());
        };
        flip_a_bit(&self.env, &files[file as usize], chosen >> 8)
    }

    /// Answers clients, over HTTP as well if the node is a gateway.
    async fn answer(&self, running: &Rc<Running>) -> Result<Infallible, Box<dyn Error>> {
        if let Some(gateway) = &self.gateway {
            let (group, chunks) = (Arc::clone(&running.group), Arc::clone(&running.chunks));
            gateway.start(&self.env, group, chunks).await?;
        }
        let (sender, mut questions) = mpsc::channel::<Question>(QUESTIONS_AT_ONCE);
        self.questions.replace(Some(sender));
        while let Some(question) = questions.recv().await {
            spawn_local(question(Rc::clone(running)));
        }
        Err("nobody can ask any more".into())
    }

    fn address(&self) -> String {
        format!("{}:{PORT}", self.host)
    }

    async fn open(&self, folder: PathBuf) -> Result<RaftMetadata, Box<dyn Error>> {
        let mut nodes = addresses();
        nodes.insert(self.id, self.address());
        let settings = RaftSettings {
            node_id: self.id,
            nodes,
            snapshot_every: SNAPSHOT_EVERY,
            silence: self.silence,
            garbage: self.sweeping.limits,
        };
        let env = self.env.clone();
        Ok(match self.mistake {
            None => RaftMetadata::open(env, folder, settings).await?,
            Some(mistake) => {
                RaftMetadata::open_with_mistake(env, folder, settings, mistake).await?
            }
        })
    }
}

fn flip_a_bit(env: &Env, path: &Path, chosen: u64) -> io::Result<()> {
    let file = env.disk.open_or_create(path)?;
    let Some(at) = (chosen >> 3).checked_rem(file.size()?) else {
        return Ok(());
    };
    let mut byte = [0];
    file.read_at(at, &mut byte)?;
    file.write_at(at, &[byte[0] ^ 1 << (chosen % 8)])?;
    // turmoil would otherwise write this into the file that replaces it.
    file.sync()
}

struct OneChunk;

impl Chunks for OneChunk {
    fn put(&self, id: ChunkId, _: Bytes) -> Reply<'_, ()> {
        Box::pin(async move { self.get(id).await.map(drop) })
    }

    fn get(&self, id: ChunkId) -> Reply<'_, Bytes> {
        let found = (id == ChunkId::of(CHUNK)).then(|| Bytes::from_static(CHUNK));
        Box::pin(async move { found.ok_or(StoreError::NotFound(id)) })
    }

    fn confirm(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        Box::pin(pending())
    }
}

impl NodeChunks for OneChunk {
    fn have(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<bool>> {
        Box::pin(pending())
    }
}

fn accept(listener: Box<dyn Listener>) -> impl Stream<Item = Connection> {
    stream::unfold(listener, |listener| async move {
        let (connection, _) = listener.accept().await.unwrap();
        Some((connection, listener))
    })
}

struct Cut {
    links: Vec<(NodeId, NodeId)>,
    until: Duration,
}

struct Delay {
    nodes: (NodeId, NodeId),
    up_to: Duration,
    until: Duration,
}

struct WrongClock {
    node: NodeId,
    hours: i64,
    until: Duration,
}

/// The nodes, their network, and what is wrong with either at the moment.
pub struct Cluster {
    pub nodes: Vec<Rc<Node>>,
    cuts: Vec<Cut>,
    delays: Vec<Delay>,
    wrong_clocks: Vec<WrongClock>,
    cut_links: BTreeSet<(NodeId, NodeId)>,
    /// Until then, node 1 can have the only copy of the group. No node could replace that disk.
    anything_committed: bool,
    pub copies: Option<Copies>,
}

impl Cluster {
    pub fn start(sim: &mut Sim<'_>, seed: u64, mistake: Option<Mistake>) -> Self {
        let node = |id| Node {
            mistake,
            ..Node::new(id, seed)
        };
        Self::start_nodes(sim, NODES.map(node))
    }

    pub fn start_five(sim: &mut Sim<'_>, seed: u64, silence: SilenceLimits) -> Self {
        let node = |id| Node {
            silence,
            ..Node::new(id, seed)
        };
        Self::start_nodes(sim, FIVE.map(node))
    }

    /// The nodes also store chunks and take uploads.
    pub fn start_with_gateways(
        sim: &mut Sim<'_>,
        seed: u64,
        part_size: u32,
        proposals: &Proposals,
    ) -> Self {
        let node = |id| Node {
            gateway: Some(Gateway::new(Arc::clone(proposals), part_size)),
            ..Node::new(id, seed)
        };
        Self::start_nodes(sim, NODES.map(node))
    }

    pub fn start_five_with_gateways(
        sim: &mut Sim<'_>,
        seed: u64,
        part_size: u32,
        proposals: &Proposals,
        silence: SilenceLimits,
    ) -> Self {
        let node = |id| Node {
            gateway: Some(Gateway::new(Arc::clone(proposals), part_size)),
            silence,
            ..Node::new(id, seed)
        };
        Self::start_nodes(sim, FIVE.map(node))
    }

    /// `chunks` are all that the clients will upload.
    pub fn start_sweeping(
        sim: &mut Sim<'_>,
        seed: u64,
        silence: SilenceLimits,
        sweeping: Sweeping,
        chunks: BTreeSet<ChunkId>,
    ) -> Self {
        let proposals = Proposals::default();
        let node = |id| Node {
            gateway: Some(Gateway::new(Arc::clone(&proposals), PART)),
            silence,
            sweeping,
            mistake: sweeping.mistake_with_list,
            ..Node::new(id, seed)
        };
        Self {
            copies: Some(Copies::of(chunks)),
            ..Self::start_nodes(sim, FIVE.map(node))
        }
    }

    /// Only the first three are there from the start. Each of the others joins once it is started.
    pub fn start_growing(
        sim: &mut Sim<'_>,
        seed: u64,
        part_size: u32,
        proposals: &Proposals,
        silence: SilenceLimits,
    ) -> Self {
        let node = |id| Node {
            gateway: Some(Gateway::new(Arc::clone(proposals), part_size)),
            silence,
            down: Cell::new(if NODES.contains(&id) {
                Duration::ZERO
            } else {
                FOREVER
            }),
            ..Node::new(id, seed)
        };
        Self::start_nodes(sim, SEVEN.map(node))
    }

    fn start_nodes<const SIZE: usize>(sim: &mut Sim<'_>, nodes: [Node; SIZE]) -> Self {
        let nodes = nodes.map(Rc::new);
        for node in &nodes {
            Self::start_node(sim, node);
        }
        Self {
            nodes: nodes.into(),
            cuts: Vec::new(),
            delays: Vec::new(),
            wrong_clocks: Vec::new(),
            cut_links: BTreeSet::new(),
            anything_committed: false,
            copies: None,
        }
    }

    fn start_node(sim: &mut Sim<'_>, node: &Rc<Node>) {
        let living = Rc::clone(node);
        sim.host(&*node.host, move || {
            let node = Rc::clone(&living);
            async move { node.live().await }
        });
    }

    /// Starts another machine with the number of a node, and with an empty disk.
    pub fn start_twin(sim: &mut Sim<'_>, seed: u64, id: NodeId) -> Rc<Node> {
        let twin = Node {
            host: format!("twin-{id}"),
            ..Node::new(id, !seed)
        };
        let twin = Rc::new(twin);
        Self::start_node(sim, &twin);
        twin
    }

    /// Call this before the first step.
    pub fn check_disks_within(&self, period: Duration) {
        for node in &self.nodes {
            node.check_period.set(period);
        }
    }

    pub fn node(&self, id: NodeId) -> Rc<Node> {
        Rc::clone(self.nodes.iter().find(|node| node.id == id).unwrap())
    }

    pub fn inject(&mut self, sim: &mut Sim<'_>, fault: &Fault) {
        let until = fault.end();
        match &fault.event {
            Event::Crash { node, crash } => self.crash(sim, &self.node(*node), *crash),
            Event::ChangeDisk { node, disk, crash } => {
                let node = self.node(*node);
                self.crash(sim, &node, *crash);
                if self.anything_committed {
                    node.data_disk.set(*disk);
                    if let Some(copies) = &mut self.copies {
                        copies.lose(node.id);
                    }
                }
            }
            Event::CrashInDiskJob { node, calls, crash } => {
                let node = self.node(*node);
                node.after_disk_job.set(Some(*crash));
                node.disk.break_after(*calls, DiskFault::Stop);
            }
            Event::Damage { node, chosen } => self.node(*node).damage.borrow_mut().push(*chosen),
            Event::Split { links, .. } => {
                let links = links.clone();
                self.cuts.push(Cut { links, until });
            }
            Event::Delay { nodes, up_to, .. } => {
                let (nodes, up_to) = (*nodes, *up_to);
                self.delays.push(Delay {
                    nodes,
                    up_to,
                    until,
                });
            }
            Event::WrongClock { node, hours, .. } => {
                let (node, hours) = (*node, *hours);
                self.wrong_clocks.push(WrongClock { node, hours, until });
                self.set_clocks();
            }
            Event::PassTime(time) => {
                for node in &self.nodes {
                    node.pass_time(*time);
                }
            }
        }
        self.set_links(sim);
    }

    /// Call this after every step.
    pub fn watch(&mut self, sim: &mut Sim<'_>) {
        if let Some(copies) = &mut self.copies {
            copies.step(&self.nodes);
        }
        for node in self.nodes.clone() {
            if let Some(failure) = node.failure.take() {
                panic!("{failure}");
            }
            if node.disk.fault_reached() {
                let crash = node.after_disk_job.take().unwrap();
                node.disk_jobs_cut_short
                    .set(node.disk_jobs_cut_short.get() + 1);
                self.crash(sim, &node, crash);
            }
        }
        if !self.anything_committed {
            self.anything_committed = self.nodes.iter().any(|node| node.has_a_map());
        }
        let (now, before) = (sim.elapsed(), self.cuts.len() + self.delays.len());
        self.cuts.retain(|cut| cut.until > now);
        self.delays.retain(|delay| delay.until > now);
        if self.cuts.len() + self.delays.len() != before {
            self.set_links(sim);
        }
        if self.wrong_clocks.iter().any(|wrong| wrong.until <= now) {
            self.wrong_clocks.retain(|wrong| wrong.until > now);
            self.set_clocks();
        }
    }

    fn set_clocks(&self) {
        for node in &self.nodes {
            let mut wrong = self.wrong_clocks.iter().rev();
            let last = wrong.find(|wrong| wrong.node == node.id);
            node.set_clock(last.map_or(0, |wrong| wrong.hours));
        }
    }

    /// Nothing breaks after this, though a node may still be away for a moment.
    pub fn end_faults(&mut self) {
        for node in &self.nodes {
            node.after_disk_job.take();
            node.disk.repair();
        }
    }

    pub fn crash(&mut self, sim: &mut Sim<'_>, node: &Node, crash: Crash) {
        if let Some(copies) = &mut self.copies {
            copies.count(&self.nodes);
        }
        node.down.set(crash.down);
        node.questions.take();
        node.store.take();
        node.after_disk_job.take();
        if let Some(gateway) = &node.gateway {
            gateway.die();
        }
        // redb would otherwise save its state while the node is dropped.
        node.disk.break_after(0, DiskFault::Stop);
        // tokio closes the connections of a dead node in an order that no seed controls, so
        // neither the others nor the trace hear of it. The others notice once they send something.
        let links = self.links_of(node.id);
        let until = sim.elapsed() + crash.down;
        self.cuts.push(Cut { links, until });
        self.set_links(sim);
        with_default(NoSubscriber::default(), || {
            if crash.kind == CrashKind::PowerCut {
                sim.crash(host(node.id));
            }
            sim.bounce(host(node.id));
        });
        if crash.kind == CrashKind::Kill {
            self.cuts.pop();
            self.set_links(sim);
        }
        node.disk.repair();
    }

    /// From now on, nobody hears of the node, which does not even refuse a connection.
    pub fn freeze(&mut self, sim: &Sim<'_>, node: NodeId) {
        for (from, to) in self.links_of(node) {
            sim.hold(host(from), host(to));
        }
        self.set_links(sim);
    }

    /// Everything that was sent to the frozen node or by it now arrives.
    pub fn thaw(&mut self, sim: &Sim<'_>, node: NodeId) {
        for (from, to) in self.links_of(node) {
            sim.release(host(from), host(to));
        }
        self.set_links(sim);
    }

    /// Both directions of every link between this node and the others.
    pub fn links_of(&self, node: NodeId) -> Vec<(NodeId, NodeId)> {
        let others = self.nodes.iter().map(|other| other.id);
        let others = others.filter(|other| *other != node);
        others
            .flat_map(|other| [(node, other), (other, node)])
            .collect()
    }

    fn set_links(&mut self, sim: &Sim<'_>) {
        let cuts = self.cuts.iter();
        let cut_links: BTreeSet<_> = cuts.flat_map(|cut| cut.links.clone()).collect();
        for (from, to) in self.cut_links.difference(&cut_links) {
            sim.repair_oneway(host(*from), host(*to));
        }
        for (from, to) in cut_links.difference(&self.cut_links) {
            sim.partition_oneway(host(*from), host(*to));
        }
        self.cut_links = cut_links;

        let ids: Vec<_> = self.nodes.iter().map(|node| node.id).collect();
        let pairs = ids
            .iter()
            .enumerate()
            .flat_map(|(index, one)| ids[index + 1..].iter().map(move |other| (*one, *other)));
        for (one, other) in pairs {
            let delays = self.delays.iter();
            let here = delays.filter(|delay| [(one, other), (other, one)].contains(&delay.nodes));
            let longest = here.map(|delay| delay.up_to).max();
            let longest = longest.unwrap_or(USUAL_DELAY);
            sim.set_link_max_message_latency(host(one), host(other), longest);
        }
    }
}
