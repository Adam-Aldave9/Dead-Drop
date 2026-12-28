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
        Arc, Mutex, Weak,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::{Stream, stream};
use tokio::{
    sync::{mpsc, oneshot},
    task::spawn_local,
    time::Instant,
};
use tracing::subscriber::{NoSubscriber, with_default};
use turmoil::Sim;
use video_env::{
    Clock, Connection, Env, Listener,
    sim::{Fault as DiskFault, SimDisk},
};
use video_meta::{
    Applied, GroupMetadata, Mistake, Profile, RaftMetadata, RaftSettings, RaftStorage, RemoteGroup,
    SilenceLimits, State, Watched,
};
use video_rpc::{ClusterChunks, KnownMap, MetadataServices, Services};
use video_sim::CrashKind;
use video_storage::{ChunkStore, Deletion, DiskCheck, Repair};
use video_types::{
    ChunkId, CommandSet, Counters, Entry, EventLog, FailureDomain, GarbageLimits, InstanceId,
    LiveList, LiveLists, LogPosition, Metadata, Node as MapNode, NodeChunks, NodeId, NodeState,
    Outcome, Reply, StoreError, Timestamp, ToolVersion,
};

use crate::{
    clients::only_members,
    faults::{Crash, Event, Fault},
    gateway::{
        Gateway, PART, Proposals, chunk_files, chunk_of, chunk_path, intact_chunks, is_damaged,
    },
    leases::{Analytics, Workers},
    outbox::AllEvents,
    run_log::RunLog,
    sweep::Copies,
    uploads::FOREVER,
};

/// They keep the metadata.
pub const NODES: [NodeId; 3] = [NodeId::new(1), NodeId::new(2), NodeId::new(3)];
/// The last two only store chunks and serve clients.
pub const FIVE: [NodeId; 5] = [NODES[0], NODES[1], NODES[2], NodeId::new(4), NodeId::new(5)];

/// The last one joins later.
pub const SIX: [NodeId; 6] = [FIVE[0], FIVE[1], FIVE[2], FIVE[3], FIVE[4], NodeId::new(6)];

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
    pub mistake: Option<video_storage::Mistake>,
    /// One that the leader makes with the list.
    pub mistake_with_list: Option<Mistake>,
    /// How long a job of the chunk store or of the sweep may wait for a thread.
    pub longest_wait: Duration,
}

/// The metadata as the clients of a node see it.
pub trait Group: Metadata + video_types::Cluster + LiveLists {}

impl<T: Metadata + video_types::Cluster + LiveLists> Group for T {}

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
    /// Since [`take_applied`](Self::take_applied) was last called.
    applied: Applied,
    mistake: Option<Mistake>,
    /// Where it publishes events while it leads. It reaches the log even if it reaches no other
    /// node.
    events: RefCell<Option<Arc<dyn EventLog>>>,
    /// What it is built for, from its next start on.
    pub tool: RefCell<ToolVersion>,
    sweeping: Sweeping,
    /// `None` while the node is down, or if it only keeps metadata.
    store: RefCell<Option<ChunkStore>>,
    last_list: Arc<Mutex<LastList>>,
    /// Without one, the node only keeps metadata.
    pub gateway: Option<Gateway>,
    down: Cell<Duration>,
    /// The time in which it checks all its chunks.
    check_period: Cell<Duration>,
    /// The most bytes of chunks that it takes from its next start on.
    room: Cell<u64>,
    /// Bits that flip as soon as the node runs.
    damage: RefCell<Vec<u64>>,
    /// The chunks that these have hit, each with the number of its disk, until they are whole again
    /// or gone.
    damaged: RefCell<BTreeSet<(u32, ChunkId)>>,
    /// How long the node will stay away once it has saved the ages of its chunks.
    stopping: Cell<Option<Duration>>,
    has_stopped: Cell<bool>,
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
            applied: Applied::default(),
            mistake: None,
            events: RefCell::default(),
            tool: RefCell::new(ToolVersion::current()),
            // Nothing goes before a test lets a day pass.
            sweeping: Sweeping {
                deletion: Deletion::Delete,
                ..Sweeping::default()
            },
            store: RefCell::default(),
            last_list: Arc::default(),
            gateway: None,
            down: Cell::default(),
            check_period: Cell::new(DiskCheck::WEEK),
            room: Cell::new(u64::MAX),
            damage: RefCell::default(),
            damaged: RefCell::default(),
            stopping: Cell::default(),
            has_stopped: Cell::default(),
            questions: RefCell::default(),
            after_disk_job: Cell::default(),
            disk_jobs_cut_short: Cell::default(),
            failure: RefCell::default(),
        }
    }

    /// Whether the node can still sweep its copy of a chunk that a video uses, with a list from
    /// before the commit. The copy is safe if that list expires before the copy is old enough.
    pub fn may_sweep(&self, chunk: ChunkId, unused_for: Duration) -> bool {
        let limits = self.sweeping.limits;
        let last = self.last_list.lock().unwrap();
        let is_expired = last.asked_at.is_none_or(|at| {
            let age = self.env.clock.instant().saturating_duration_since(at);
            age >= limits.list()
        });
        let lacks = |list: &LiveList| !list.contains(chunk);
        let may_lack = last.is_asking || (!is_expired && last.list.as_ref().is_some_and(lacks));
        may_lack && unused_for + limits.list() >= limits.unused()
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

    pub fn now(&self) -> Timestamp {
        self.clock.now()
    }

    pub fn store(&self) -> Option<ChunkStore> {
        self.store.borrow().clone()
    }

    /// `None` while the node is down, or if it keeps no metadata.
    pub fn state(&self) -> Option<State> {
        let metadata = self.metadata.borrow().upgrade()?;
        Some(metadata.state())
    }

    /// The commands that the node has applied, also before it last died.
    pub fn take_applied(&self) -> Vec<(LogPosition, Entry, Outcome)> {
        std::mem::take(&mut *self.applied.lock().unwrap())
    }

    pub fn leads(&self) -> bool {
        let metadata = self.metadata.borrow().upgrade();
        metadata.is_some_and(|metadata| metadata.leads())
    }

    /// Those of its current disk that are damaged, whether the node knows it or not.
    pub fn damaged_chunks(&self) -> BTreeSet<ChunkId> {
        let damaged = self.damaged.borrow();
        let here = damaged
            .iter()
            .filter(|(disk, _)| *disk == self.data_disk.get());
        here.map(|(_, id)| *id).collect()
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
                let (room, deletion) = (self.room.get(), self.sweeping.deletion);
                let env = self.storage_env();
                self.find_damage()?;
                let store = Gateway::open_store(env, &data_dir, room, deletion).await?;
                if let Some(mistake) = self.sweeping.mistake {
                    store.make_mistake(mistake).await?;
                }
                Some(store)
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
        tokio::spawn(video_rpc::serve(
            accept(listener.await?),
            services,
            pending(),
        ));

        let own_store = store.clone();
        let counters = || {
            let own = own_store.as_ref().map(ChunkStore::counters);
            let own = own.unwrap_or_default();
            Counters {
                chunks: self.id.get(),
                missing: own.missing,
                missing_extra: own.missing_extra,
                ..Counters::default()
            }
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
                commands: CommandSet::NEWEST,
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
        let events = self.events.borrow().clone();
        let publish_events = async {
            match &events {
                Some(log) => metadata.publish_events(&**log).await,
                None => pending().await,
            }
        };
        tokio::select! {
            error = metadata.stopped() => Err(error.into()),
            error = create_group => Err(error.into()),
            never = metadata.watch_nodes() => never,
            never = metadata.replace_lost_disks() => never,
            never = metadata.process_older_videos() => never,
            never = metadata.end_lost_leases() => never,
            never = publish_events => never,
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
            store: store.clone(),
            live_lists: Arc::new(Listed {
                group: Arc::clone(&running.group),
                clock: Arc::clone(&self.env.clock),
                last: Arc::clone(&self.last_list),
            }),
            chunks: Arc::clone(&running.chunks),
            map: Arc::clone(&running.map),
            limits: self.sweeping.limits,
        };
        tokio::select! {
            never = repair.keep_repairing() => never,
            never = disk_check.keep_checking() => never,
            never = self.keep_meddling(&store) => never,
        }
    }

    /// Only the node itself can reach its disk.
    async fn keep_meddling(&self, store: &ChunkStore) -> ! {
        loop {
            for chosen in self.damage.take() {
                // If this fails, the node is about to crash.
                let _ = self.damage_any(chosen);
            }
            let disk = self.data_disk.get();
            self.damaged.borrow_mut().retain(|(on, id)| {
                *on != disk || is_damaged(&self.env, &self.data_dir(), *id).unwrap_or(true)
            });
            if self.stopping.get().is_some() && !self.has_stopped.get() {
                // The same.
                let _ = store.close().await;
                self.has_stopped.set(true);
            }
            self.env.clock.sleep(POLL).await;
        }
    }

    /// A power cut can undo that the node deleted or replaced a damaged file.
    fn find_damage(&self) -> io::Result<()> {
        for file in chunk_files(&self.env, &self.data_dir())? {
            let id = chunk_of(&file);
            if is_damaged(&self.env, &self.data_dir(), id)? {
                self.damaged.borrow_mut().insert((self.data_disk.get(), id));
            }
        }
        Ok(())
    }

    fn damage_any(&self, chosen: u64) -> io::Result<()> {
        let files = chunk_files(&self.env, &self.data_dir())?;
        let Some(file) = chosen.checked_rem(files.len() as u64) else {
            return Ok(());
        };
        let file = &files[file as usize];
        let id = chunk_of(file);
        self.damaged.borrow_mut().insert((self.data_disk.get(), id));
        flip_a_bit(&self.env, file, chosen >> 8)
    }

    /// Answers clients, over HTTP as well if the node is a gateway.
    async fn answer(&self, running: &Rc<Running>) -> Result<Infallible, Box<dyn Error>> {
        if let Some(gateway) = &self.gateway {
            let (group, chunks) = (Arc::clone(&running.group), Arc::clone(&running.chunks));
            let map = Arc::clone(&running.map);
            gateway.start(&self.env, group, chunks, map).await?;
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
        let watched = Watched {
            mistake: self.mistake,
            applied: Arc::clone(&self.applied),
            tool: self.tool.borrow().clone(),
        };
        Ok(RaftMetadata::open_watched(self.env.clone(), folder, settings, watched).await?)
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

/// What a node goes by when it sweeps.
#[derive(Default)]
struct LastList {
    list: Option<LiveList>,
    asked_at: Option<Instant>,
    /// The answer can be on its way, and be from before the last commit.
    is_asking: bool,
}

struct Listed {
    group: Arc<dyn Group>,
    clock: Arc<dyn Clock>,
    last: Arc<Mutex<LastList>>,
}

impl LiveLists for Listed {
    fn live_list(&self, known: Option<LogPosition>) -> Reply<'_, Option<LiveList>> {
        Box::pin(async move {
            let asked_at = self.clock.instant();
            let _asking = Asking::new(&self.last);
            let answer = self.group.live_list(known).await?;
            let mut last = self.last.lock().unwrap();
            last.asked_at = Some(asked_at);
            if let Some(list) = &answer {
                last.list = Some(list.clone());
            }
            drop(last);
            Ok(answer)
        })
    }
}

/// Ends with the question, even if the node stops waiting for the answer.
struct Asking<'a>(&'a Mutex<LastList>);

impl<'a> Asking<'a> {
    fn new(last: &'a Mutex<LastList>) -> Self {
        last.lock().unwrap().is_asking = true;
        Self(last)
    }
}

impl Drop for Asking<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().is_asking = false;
    }
}

struct OneChunk;

impl NodeChunks for OneChunk {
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

struct FullDisk {
    node: NodeId,
    until: Duration,
}

/// The bytes of a disk that has no room for another chunk.
const FULL: u64 = 0;

/// The nodes, their network, and what is wrong with either at the moment.
pub struct Cluster {
    pub nodes: Vec<Rc<Node>>,
    cuts: Vec<Cut>,
    delays: Vec<Delay>,
    wrong_clocks: Vec<WrongClock>,
    full_disks: Vec<FullDisk>,
    cut_links: BTreeSet<(NodeId, NodeId)>,
    /// Those that have not joined yet and those that will never return. Nothing happens to them.
    pub absent: BTreeSet<NodeId>,
    /// Whether all three metadata nodes have everything, so that one of them could lose its disk.
    metadata_is_whole: bool,
    /// Until then, node 1 can have the only copy of the group. No node could replace that disk.
    anything_committed: bool,
    pub copies: Option<Copies>,
    pub workers: Option<Workers>,
    pub analytics: Option<Analytics>,
    log: Option<Arc<RunLog>>,
    pub all_events: Option<Rc<RefCell<AllEvents>>>,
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

    /// All of them publish to the same log.
    pub fn start_five_with_events(
        sim: &mut Sim<'_>,
        seed: u64,
        silence: SilenceLimits,
        log: &Arc<dyn EventLog>,
        mistake: Option<Mistake>,
    ) -> Self {
        let node = |id| Node {
            silence,
            mistake,
            events: RefCell::new(Some(Arc::clone(log))),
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

    /// `chunks` are all that the clients will upload. Only the first five nodes are there from the
    /// start.
    pub fn start_sweeping<const SIZE: usize>(
        sim: &mut Sim<'_>,
        seed: u64,
        nodes: [NodeId; SIZE],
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
            down: Cell::new(if FIVE.contains(&id) {
                Duration::ZERO
            } else {
                FOREVER
            }),
            ..Node::new(id, seed)
        };
        let absent = nodes.iter().filter(|id| !FIVE.contains(id));
        Self {
            copies: Some(Copies::of(chunks)),
            absent: absent.copied().collect(),
            ..Self::start_nodes(sim, nodes.map(node))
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
            full_disks: Vec::new(),
            cut_links: BTreeSet::new(),
            absent: BTreeSet::new(),
            metadata_is_whole: false,
            anything_committed: false,
            copies: None,
            workers: None,
            analytics: None,
            log: None,
            all_events: None,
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

    /// All gateways say there what they send. Call this before the first step.
    pub fn use_log(&mut self, log: &Arc<RunLog>) {
        self.log = Some(Arc::clone(log));
        for gateway in self.nodes.iter().filter_map(|node| node.gateway.as_ref()) {
            gateway.events.replace(Some(Arc::clone(log) as Arc<_>));
        }
    }

    /// Whoever leads publishes there what changes. Call this before the first step.
    pub fn let_leaders_publish(&mut self, log: &Arc<RunLog>) {
        self.log = Some(Arc::clone(log));
        for node in &self.nodes {
            node.events.replace(Some(Arc::clone(log) as Arc<_>));
        }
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

    /// Whether the copies that this permanent fault costs can be spared, if it costs any.
    pub fn can_bear(&mut self, sim: &Sim<'_>, event: &Event) -> bool {
        if let Some(copies) = self.copies.as_mut().filter(|copies| copies.are_whole()) {
            copies.count(sim.elapsed(), &self.nodes);
        }
        let present = event.node().filter(|id| !self.absent.contains(id));
        let Some(node) = present.map(|id| self.node(id)) else {
            return true;
        };
        let metadata_is_safe = match event {
            Event::ChangeDisk { .. } | Event::Remove { .. } => {
                !NODES.contains(&node.id) || self.metadata_is_whole
            }
            Event::Damage { .. } => {
                let store = node.store();
                store.is_some_and(|store| store.counters().chunks > 0)
            }
            Event::Crash { .. }
            | Event::CrashInDiskJob { .. }
            | Event::Split { .. }
            | Event::Delay { .. }
            | Event::WrongClock { .. }
            | Event::PassTime(_)
            | Event::Stop { .. }
            | Event::Join { .. }
            | Event::FillDisk { .. }
            | Event::HideFromLeader { .. }
            | Event::StartLog
            | Event::StopLog => true,
        };
        let mut nodes = self.nodes.iter();
        let has_none_to_come = nodes.all(|node| node.damage.borrow().is_empty());
        let copies = self.copies.as_ref();
        metadata_is_safe && has_none_to_come && copies.is_none_or(Copies::are_whole)
    }

    /// Returns whether anything happened.
    pub fn inject(&mut self, sim: &mut Sim<'_>, fault: &Fault) -> bool {
        let until = fault.end();
        let is_about_absent = fault
            .event
            .node()
            .is_some_and(|id| self.absent.contains(&id));
        if is_about_absent && !matches!(fault.event, Event::Join { .. }) {
            return false;
        }
        let mut has_happened = true;
        match &fault.event {
            Event::Crash { node, crash } => self.crash(sim, &self.node(*node), *crash),
            Event::ChangeDisk { node, disk, crash } => {
                let node = self.node(*node);
                self.crash(sim, &node, *crash);
                has_happened = self.anything_committed;
                if has_happened {
                    node.data_disk.set(*disk);
                    self.metadata_is_whole &= !NODES.contains(&node.id);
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
            Event::Stop { node, down } => self.node(*node).stopping.set(Some(*down)),
            Event::Join { node } => {
                self.absent.remove(node);
                self.restart(sim, *node);
            }
            Event::Remove { node } => {
                let node = self.node(*node);
                let crash = Crash {
                    kind: CrashKind::PowerCut,
                    down: FOREVER,
                };
                self.crash(sim, &node, crash);
                self.absent.insert(node.id);
                self.metadata_is_whole &= !NODES.contains(&node.id);
                if let Some(copies) = &mut self.copies {
                    copies.lose(node.id);
                }
            }
            Event::FillDisk { node, .. } => {
                self.node(*node).room.set(FULL);
                self.restart(sim, *node);
                self.full_disks.push(FullDisk { node: *node, until });
            }
            Event::HideFromLeader { node, .. } => {
                let leader = self.nodes.iter().find(|node| node.leads());
                if let Some(leader) = leader.filter(|leader| leader.id != *node) {
                    let links = vec![(*node, leader.id), (leader.id, *node)];
                    self.cuts.push(Cut { links, until });
                }
            }
            Event::StartLog => self.log.as_ref().unwrap().start(),
            Event::StopLog => self.log.as_ref().unwrap().stop(),
        }
        if has_happened
            && fault.event.is_permanent()
            && let Some(copies) = &mut self.copies
        {
            copies.expect_a_loss(sim.elapsed());
        }
        // This also sets the usual delay, which is another one before the first fault.
        if !fault.event.is_about_the_log() {
            self.set_links(sim);
        }
        has_happened
    }

    /// Call this after every step.
    pub fn watch(&mut self, sim: &mut Sim<'_>) {
        if let Some(copies) = &mut self.copies {
            let mut nodes = self.nodes.iter();
            let is_down = |node: &Rc<Node>| node.store.borrow().is_none();
            let any_down = nodes.any(|node| is_down(node) && !self.absent.contains(&node.id));
            let is_in_trouble = any_down || !self.cut_links.is_empty();
            copies.step(sim.elapsed(), &self.nodes, is_in_trouble);
        }
        if let Some(analytics) = &mut self.analytics {
            analytics.step(sim);
        }
        match (&mut self.workers, &self.all_events) {
            (Some(workers), _) => workers.step(sim, &self.nodes),
            (None, Some(all)) => all.borrow_mut().read(&self.nodes),
            (None, None) => self.nodes.iter().for_each(|node| drop(node.take_applied())),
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
            if node.has_stopped.get() {
                let crash = Crash {
                    kind: CrashKind::Kill,
                    down: node.stopping.get().unwrap_or_default(),
                };
                self.crash(sim, &node, crash);
            }
        }
        let is_over = |full: &mut FullDisk| full.until <= sim.elapsed();
        for full in self.full_disks.extract_if(.., is_over).collect::<Vec<_>>() {
            self.node(full.node).room.set(u64::MAX);
            if !self.absent.contains(&full.node) {
                self.restart(sim, full.node);
            }
        }
        if !self.metadata_is_whole {
            self.metadata_is_whole = self.has_whole_metadata();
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

    /// Whether all metadata nodes are members of the group and know the same.
    fn has_whole_metadata(&self) -> bool {
        let known = NODES.map(|id| {
            let metadata = self.node(id).metadata.borrow().upgrade()?;
            Some((metadata.state(), metadata.members()))
        });
        let [Some(first), Some(second), Some(third)] = known else {
            return false;
        };
        first == second && second == third && first.1 == only_members(first.0.cluster_map())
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

    fn restart(&mut self, sim: &mut Sim<'_>, node: NodeId) {
        let crash = Crash {
            kind: CrashKind::Kill,
            down: Duration::ZERO,
        };
        self.crash(sim, &self.node(node), crash);
    }

    pub fn crash(&mut self, sim: &mut Sim<'_>, node: &Node, crash: Crash) {
        if let Some(copies) = &mut self.copies {
            copies.count(sim.elapsed(), &self.nodes);
        }
        node.down.set(crash.down);
        node.questions.take();
        node.store.take();
        *node.last_list.lock().unwrap() = LastList::default();
        node.stopping.take();
        node.has_stopped.take();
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
        let lasts = match crash.kind {
            CrashKind::Kill => Duration::ZERO,
            CrashKind::PowerCut => crash.down,
        };
        if let Some(workers) = &mut self.workers {
            workers.lose(sim, node.id, lasts);
        }
        if let Some(analytics) = &mut self.analytics {
            analytics.lose(sim, node.id, lasts);
        }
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
