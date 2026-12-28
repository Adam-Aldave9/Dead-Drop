//! Nodes lack chunks and get them from the others, while nodes, disks and the leader fail. The test
//! itself plays the leader, so it decides what every node knows and when.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

mod counts;
mod crashes;
mod disk_checks;
mod heat;
mod limits;
mod moves;
mod orders;
mod rounds;
mod sweeps;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    future::pending,
    io::ErrorKind,
    net::Ipv4Addr,
    path::Path,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::stream;
use tokio::time::Instant;
use turmoil::Sim;
use video_env::{
    Clock, EntryKind, Env,
    sim::{Fault, SimDisk},
};
use video_placement::rank;
use video_rpc::{ClusterChunks, KnownMap, RemoteChunks, Services};
use video_sim::CrashKind;
use video_storage::{ChunkStore, DataDir, Decision, Deletion, DiskCheck, Mistake, Repair};
use video_types::{
    ChunkId, Chunks, ClusterMap, CommandSet, Epoch, FailureDomain, GarbageLimits, Homes, HotList,
    InstanceId, LiveList, LiveLists, LogPosition, Missing, News, Node as MapNode, NodeChunks,
    NodeId, NodeState, Reply, StoreError, Timestamp,
};

const NODES: [u64; 5] = [1, 2, 3, 4, 5];
const ROOT: &str = "/data";
const NO_LIMIT: u64 = u64::MAX;
/// The same as in the loop.
const EVERY: Duration = Duration::from_secs(30);
const FETCHES: usize = 4;
const UNUSED: Duration = Duration::from_secs(24 * 60 * 60);
/// Far less than the time until the next round.
const SOON: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(5);
const LONGEST_DELAY: Duration = Duration::from_millis(10);

fn host(node: u64) -> String {
    format!("node-{node}")
}

fn chunk(number: u32, size: usize) -> (ChunkId, Bytes) {
    let data: Bytes = number
        .to_le_bytes()
        .into_iter()
        .cycle()
        .take(size)
        .collect();
    (ChunkId::of(&data), data)
}

fn chunks(numbers: std::ops::Range<u32>, size: usize) -> BTreeMap<ChunkId, Bytes> {
    numbers.map(|number| chunk(number, size)).collect()
}

fn map(epoch: u64, up: &[u64], down: &[u64]) -> ClusterMap {
    let node = |number: &u64, state| {
        let node = MapNode {
            instance_id: InstanceId::from_bytes([*number as u8; 16]),
            address: format!("{}:9000", host(*number)),
            capacity: 1,
            failure_domain: FailureDomain::new(host(*number)),
            state,
            commands: CommandSet::NEWEST,
        };
        (NodeId::new(*number), node)
    };
    let up = up.iter().map(|number| node(number, NodeState::Up));
    let down = down.iter().map(|number| node(number, NodeState::Down));
    ClusterMap {
        epoch: Epoch::new(epoch),
        nodes: up.chain(down).collect(),
    }
}

fn homes(map: &ClusterMap, id: ChunkId) -> Vec<u64> {
    homes_of(map, id, Homes::Three)
}

fn homes_of(map: &ClusterMap, id: ChunkId, homes: Homes) -> Vec<u64> {
    let ranked = rank(id, &map.nodes).into_iter();
    ranked.take(homes.count()).map(NodeId::get).collect()
}

/// Every node asks this one, over no network.
struct Leader {
    clock: Arc<dyn Clock>,
    list: Mutex<Option<LiveList>>,
    /// How many milliseconds an answer takes, after the leader has built the list.
    delay: AtomicU64,
    /// These nodes cannot reach it.
    cut_off: Mutex<BTreeSet<u64>>,
}

struct LineToLeader {
    node: u64,
    leader: Arc<Leader>,
}

impl Leader {
    fn new(env: &Env) -> Self {
        Self {
            clock: Arc::clone(&env.clock),
            list: Mutex::default(),
            delay: AtomicU64::default(),
            cut_off: Mutex::default(),
        }
    }

    fn says(&self, version: u64, live: impl IntoIterator<Item = ChunkId>) {
        let list = LiveList::new(LogPosition::new(version), live.into_iter().collect());
        *self.list.lock().unwrap() = Some(list);
    }

    fn vanishes(&self) {
        self.list.lock().unwrap().take();
    }

    fn takes(&self, delay: Duration) {
        let delay = delay.as_millis() as u64;
        self.delay.store(delay, Ordering::Relaxed);
    }
}

impl LiveLists for LineToLeader {
    fn live_list(&self, known: Option<LogPosition>) -> Reply<'_, Option<LiveList>> {
        let leader = &self.leader;
        let is_cut_off = leader.cut_off.lock().unwrap().contains(&self.node);
        let list = leader.list.lock().unwrap().clone();
        let list = list.filter(|_| !is_cut_off);
        let delay = Duration::from_millis(leader.delay.load(Ordering::Relaxed));
        Box::pin(async move {
            if !delay.is_zero() {
                leader.clock.sleep(delay).await;
            }
            let list = list.ok_or_else(|| StoreError::Unavailable("there is no leader".into()))?;
            Ok((known != Some(list.version())).then_some(list))
        })
    }
}

/// What the nodes have asked each other.
#[derive(Default)]
struct Log {
    questions: AtomicUsize,
    /// The node that was asked, and the chunk, in order of time.
    reads: Mutex<Vec<(u64, ChunkId)>>,
    /// The nodes that have looked for the chunks of a question, in order of time.
    looked: Mutex<Vec<u64>>,
    /// These nodes look, but keep the answer to themselves for now.
    held: Mutex<BTreeSet<u64>>,
}

struct Watched {
    env: Env,
    node: u64,
    store: ChunkStore,
    log: Arc<Log>,
}

impl NodeChunks for Watched {
    fn put(&self, id: ChunkId, data: Bytes) -> Reply<'_, ()> {
        self.store.put(id, data)
    }

    fn get(&self, id: ChunkId) -> Reply<'_, Bytes> {
        self.log.reads.lock().unwrap().push((self.node, id));
        self.store.get(id)
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        self.store.confirm(ids)
    }

    fn have(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<bool>> {
        self.log.questions.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            let answer = self.store.have(ids).await;
            self.log.looked.lock().unwrap().push(self.node);
            while self.log.held.lock().unwrap().contains(&self.node) {
                self.env.clock.sleep(POLL).await;
            }
            answer
        })
    }
}

type Job = Box<dyn FnOnce() + Send>;

struct Running {
    store: ChunkStore,
    map: Arc<KnownMap>,
}

#[derive(Clone, Copy, Default)]
struct Sweeping {
    deletion: Deletion,
    limits: GarbageLimits,
    mistake: Option<Mistake>,
    /// How long a job of the chunk store or of the sweep may wait for a thread.
    longest_wait: Duration,
}

/// Hours can pass at once for this timer. It can also do something right before a node next looks at
/// it. The store looks while it holds the lock of a chunk, just before it decides whether to delete it.
struct Timer {
    right: Arc<dyn Clock>,
    passed: AtomicU64,
    before_next_look: Mutex<Option<Job>>,
}

impl Clock for Timer {
    fn now(&self) -> Timestamp {
        self.right.now()
    }

    fn instant(&self) -> Instant {
        if let Some(job) = self.before_next_look.lock().unwrap().take() {
            job();
        }
        let passed = self.passed.load(Ordering::Relaxed);
        self.right.instant() + Duration::from_millis(passed)
    }
}

struct Node {
    number: u64,
    env: Env,
    timer: Arc<Timer>,
    sweeping: Sweeping,
    disk: SimDisk,
    capacity: Cell<u64>,
    /// What an upload has put here before the first start.
    first_chunks: RefCell<BTreeMap<ChunkId, Bytes>>,
    /// How long no upload had used them by then.
    first_age: Duration,
    /// Learned at every start.
    newest_map: RefCell<ClusterMap>,
    hot_list: RefCell<HotList>,
    /// Otherwise it only learns maps from other nodes.
    hears_the_leader: Cell<bool>,
    leader: Arc<Leader>,
    log: Arc<Log>,
    is_down: Cell<bool>,
    /// The time in which it checks all its chunks.
    check_period: Duration,
    /// The chunk files that were whole when the node last started or looked.
    intact: RefCell<BTreeSet<ChunkId>>,
    /// The damaged files that it has moved away.
    bad: RefCell<BTreeSet<ChunkId>>,
    /// The node looks at its files as soon as it sees this.
    is_asked: Cell<bool>,
    /// `None` while it is down.
    running: RefCell<Option<Running>>,
    /// The node breaks its copy of this chunk as soon as it sees this.
    damage: Cell<Option<ChunkId>>,
    /// The node deletes this chunk as soon as it sees this, as a sweep does.
    sweep: Cell<Option<ChunkId>>,
    /// The node saves the ages of its chunks as soon as it sees this, as before a clean stop.
    is_stopping: Cell<bool>,
}

impl Node {
    async fn live(&self) -> turmoil::Result {
        while self.is_down.get() {
            self.env.clock.sleep(POLL).await;
        }
        match self.env.disk.create_dir(Path::new(ROOT)) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            created => created?,
        }
        self.env.disk.sync_dir(Path::new("/"))?;
        self.look();
        let storage_env = if self.sweeping.longest_wait.is_zero() {
            self.env.clone()
        } else {
            let env = self.env.clone();
            env.with_busy_threads(self.sweeping.longest_wait)
        };
        let data_dir = DataDir::open(storage_env.clone(), ROOT.into()).await?;
        let (capacity, deletion) = (self.capacity.get(), self.sweeping.deletion);
        let store = ChunkStore::open(data_dir, capacity, deletion).await?;
        if let Some(mistake) = self.sweeping.mistake {
            store.make_mistake(mistake).await?;
        }
        for (id, data) in self.first_chunks.take() {
            if self.first_age.is_zero() {
                store.put(id, data).await?;
            } else {
                store.put_fetched(id, data, self.first_age).await?;
            }
        }

        let map = Arc::new(KnownMap::new(self.env.clone()));
        self.tell(&map);
        let address = (Ipv4Addr::UNSPECIFIED, 9000).into();
        let listener = self.env.network.listen(address).await?;
        let connections = stream::unfold(listener, |listener| async move {
            let (connection, _) = listener.accept().await.unwrap();
            Some((connection, listener))
        });
        let services = Services {
            chunks: Arc::new(Watched {
                env: self.env.clone(),
                node: self.number,
                store: store.clone(),
                log: Arc::clone(&self.log),
            }),
            metadata: None,
            map: Arc::clone(&map),
        };
        let repair = Repair {
            env: storage_env,
            node_id: NodeId::new(self.number),
            store: store.clone(),
            live_lists: Arc::new(LineToLeader {
                node: self.number,
                leader: Arc::clone(&self.leader),
            }),
            chunks: Arc::new(ClusterChunks::new(self.env.clone(), Arc::clone(&map))),
            map: Arc::clone(&map),
            limits: self.sweeping.limits,
        };
        let disk_check = DiskCheck {
            env: self.env.clone(),
            store: store.clone(),
            period: self.check_period,
        };
        self.running.replace(Some(Running { store, map }));
        tokio::select! {
            served = video_rpc::serve(connections, services, pending()) => Ok(served?),
            never = repair.keep_repairing() => never,
            never = disk_check.keep_checking() => never,
            never = self.keep_meddling() => never,
        }
    }

    fn tell(&self, known: &KnownMap) {
        let map = self.newest_map.borrow().clone();
        if self.hears_the_leader.get() {
            known.hear(News {
                newer_map: Some(map),
                hot: self.hot_list.borrow().clone(),
                ..News::default()
            });
        } else {
            known.learn(map);
        }
    }

    /// Only the node itself can reach its disk.
    async fn keep_meddling(&self) -> ! {
        loop {
            self.env.clock.sleep(POLL).await;
            if let Some(id) = self.sweep.take() {
                let (store, limits) = (self.store(), self.sweeping.limits);
                let decide = move |unused_for| {
                    assert!(unused_for >= Some(limits.unused()), "{unused_for:?}");
                    Decision::Delete
                };
                assert!(store.delete_if(id, decide).await.unwrap());
            }
            if let Some(id) = self.damage.take() {
                let name = id.to_string();
                let path = Path::new(ROOT).join("chunks").join(&name[..2]).join(name);
                let file = self.env.disk.open_or_create(&path).unwrap();
                let mut byte = [0];
                file.read_at(7, &mut byte).unwrap();
                file.write_at(7, &[byte[0] ^ 1]).unwrap();
                // turmoil would otherwise write this into the file that replaces it.
                file.sync().unwrap();
            }
            if self.is_asked.take() {
                self.look();
            }
            if self.is_stopping.get() {
                self.store().close().await.unwrap();
                self.is_stopping.set(false);
            }
        }
    }

    fn look(&self) {
        self.intact.replace(self.look_for_chunks());
        let bad = self.env.disk.read_dir(&Path::new(ROOT).join("bad"));
        let names = bad.iter().flatten().filter_map(|file| {
            let name = file.path.file_name()?;
            name.to_str()?.parse().ok()
        });
        self.bad.replace(names.collect());
    }

    /// Reads the files themselves, because the store goes by their names.
    fn look_for_chunks(&self) -> BTreeSet<ChunkId> {
        let disk = &self.env.disk;
        let Ok(folders) = disk.read_dir(&Path::new(ROOT).join("chunks")) else {
            return BTreeSet::new();
        };
        let folders = folders.into_iter();
        let files = folders.flat_map(|folder| disk.read_dir(&folder.path).unwrap());
        let whole = files.filter_map(|file| {
            let EntryKind::File { size } = file.kind else {
                return None;
            };
            let mut data = vec![0; size as usize];
            disk.open(&file.path)
                .unwrap()
                .read_at(0, &mut data)
                .unwrap();
            let id = file.path.file_name()?.to_str()?.parse().ok()?;
            (ChunkId::of(&data) == id).then_some(id)
        });
        whole.collect()
    }

    fn store(&self) -> ChunkStore {
        self.running.borrow().as_ref().unwrap().store.clone()
    }

    fn unused_for(&self, id: ChunkId) -> Option<Duration> {
        self.running.borrow().as_ref()?.store.unused_for(id)
    }

    fn pass_time(&self, time: Duration) {
        let time = time.as_millis() as u64;
        self.timer.passed.fetch_add(time, Ordering::Relaxed);
    }

    fn has(&self, id: ChunkId) -> bool {
        self.unused_for(id).is_some()
    }

    fn missing(&self) -> Option<Missing> {
        self.running.borrow().as_ref()?.store.counters().missing
    }
}

#[derive(Debug, Clone, Copy)]
enum Act {
    /// The others notice only once they send something, as if its machine were gone.
    Lose(u64, CrashKind),
    /// Its connections close.
    Kill(u64),
    Start(u64),
}

struct Script {
    env: Env,
    nodes: Vec<Rc<Node>>,
    leader: Arc<Leader>,
    log: Arc<Log>,
    acts: RefCell<Vec<Act>>,
    /// Whether to count the copies of the chunks after every step.
    counts: Cell<bool>,
    /// The fewest copies that a chunk ever had since then, on nodes that ran.
    fewest: Cell<usize>,
    chunks: BTreeSet<ChunkId>,
}

struct Setup {
    seed: u64,
    longest_delay: Duration,
    check_period: Duration,
    /// Which chunks each node has at the start.
    copies: BTreeMap<u64, BTreeMap<ChunkId, Bytes>>,
    /// How long no upload has used them.
    age: Duration,
    map: ClusterMap,
    sweeping: Sweeping,
    /// These nodes have no room for any other chunk.
    full: BTreeSet<u64>,
}

impl Setup {
    fn new(seed: u64, map: ClusterMap) -> Self {
        Self {
            seed,
            longest_delay: LONGEST_DELAY,
            check_period: DiskCheck::WEEK,
            copies: BTreeMap::new(),
            age: Duration::ZERO,
            map,
            sweeping: Sweeping::default(),
            full: BTreeSet::new(),
        }
    }

    fn put(&mut self, node: u64, chunks: impl IntoIterator<Item = (ChunkId, Bytes)>) {
        self.copies.entry(node).or_default().extend(chunks);
    }

    /// Gives each chunk to its homes on this map.
    fn put_on_homes(&mut self, map: &ClusterMap, chunks: &BTreeMap<ChunkId, Bytes>) {
        for (id, data) in chunks {
            for home in homes(map, *id) {
                self.put(home, [(*id, data.clone())]);
            }
        }
    }

    fn play(mut self, test: impl AsyncFnOnce(Rc<Script>) + 'static) {
        let mut sim = video_sim::builder(self.seed)
            .min_message_latency(Duration::ZERO)
            .max_message_latency(self.longest_delay)
            .simulation_duration(Duration::from_secs(600))
            .build();
        let env = Env::simulated(!self.seed, SimDisk::new());
        let leader = Arc::new(Leader::new(&env));
        let log = Arc::<Log>::default();
        let copies = self.copies.values().flat_map(BTreeMap::keys);
        let chunks = copies.copied().collect();
        let nodes = NODES.map(|number| {
            let disk = SimDisk::new();
            let first_chunks = self.copies.remove(&number).unwrap_or_default();
            let stored = first_chunks.values().map(|data| data.len() as u64).sum();
            let is_full = self.full.contains(&number);
            let mut env = Env::simulated(self.seed.rotate_left(32) ^ number, disk.clone());
            let timer = Arc::new(Timer {
                right: Arc::clone(&env.clock),
                passed: AtomicU64::default(),
                before_next_look: Mutex::default(),
            });
            env.clock = Arc::clone(&timer) as Arc<_>;
            Rc::new(Node {
                number,
                env,
                timer,
                sweeping: self.sweeping,
                disk,
                capacity: Cell::new(if is_full { stored } else { NO_LIMIT }),
                first_chunks: RefCell::new(first_chunks),
                first_age: self.age,
                newest_map: RefCell::new(self.map.clone()),
                hot_list: RefCell::default(),
                hears_the_leader: Cell::new(true),
                leader: Arc::clone(&leader),
                log: Arc::clone(&log),
                is_down: Cell::default(),
                check_period: self.check_period,
                intact: RefCell::default(),
                bad: RefCell::default(),
                is_asked: Cell::default(),
                running: RefCell::default(),
                damage: Cell::default(),
                sweep: Cell::default(),
                is_stopping: Cell::default(),
            })
        });
        for node in &nodes {
            let living = Rc::clone(node);
            sim.host(host(node.number), move || {
                let node = Rc::clone(&living);
                async move {
                    let ended = node.live().await;
                    assert!(node.disk.fault_reached(), "a node gave up: {ended:?}");
                    pending().await
                }
            });
        }
        let script = Rc::new(Script {
            env,
            nodes: nodes.into(),
            leader,
            log,
            acts: RefCell::default(),
            counts: Cell::default(),
            fewest: Cell::new(usize::MAX),
            chunks,
        });
        let playing = Rc::clone(&script);
        sim.client("test", async move {
            let all_run = || {
                playing
                    .nodes
                    .iter()
                    .all(|node| node.running.borrow().is_some())
            };
            playing.until(SOON, "all nodes run", all_run).await;
            test(playing).await;
            Ok(())
        });
        while !sim.step().unwrap() {
            for act in script.acts.take() {
                script.carry_out(act, &mut sim);
            }
            script.count();
        }
    }
}

impl Script {
    fn act(&self, act: Act) {
        self.acts.borrow_mut().push(act);
    }

    fn carry_out(&self, act: Act, sim: &mut Sim<'_>) {
        match act {
            Act::Lose(node, kind) => {
                let others = NODES.into_iter().filter(|other| *other != node);
                for other in others.clone() {
                    sim.partition(host(node), host(other));
                }
                self.end(node, kind, sim);
                for other in others {
                    sim.repair(host(node), host(other));
                }
            }
            Act::Kill(node) => self.end(node, CrashKind::Kill, sim),
            Act::Start(node) => self.node(node).is_down.set(false),
        }
    }

    fn end(&self, node: u64, kind: CrashKind, sim: &mut Sim<'_>) {
        let node = self.node(node);
        node.is_down.set(true);
        node.running.take();
        node.disk.break_after(0, Fault::Stop);
        if kind == CrashKind::PowerCut {
            sim.crash(host(node.number));
        }
        sim.bounce(host(node.number));
        node.disk.repair();
    }

    fn node(&self, number: u64) -> &Node {
        &self.nodes[number as usize - 1]
    }

    fn tell(&self, nodes: &[u64], map: &ClusterMap) {
        for number in nodes {
            let node = self.node(*number);
            node.newest_map.replace(map.clone());
            if let Some(running) = &*node.running.borrow() {
                node.tell(&running.map);
            }
        }
    }

    fn count(&self) {
        if self.counts.get() {
            let copies = |id: &ChunkId| self.nodes.iter().filter(|node| node.has(*id)).count();
            let fewest = self.chunks.iter().map(copies).min().unwrap();
            self.fewest.set(fewest.min(self.fewest.get()));
        }
    }

    /// Whether these nodes have exactly the chunks that they are homes of.
    fn only_homes_have(&self, on: &[u64], map: &ClusterMap) -> bool {
        self.only_homes_have_while_hot(on, map, &BTreeSet::new())
    }

    /// The hot chunks have five homes.
    fn only_homes_have_while_hot(
        &self,
        on: &[u64],
        map: &ClusterMap,
        hot: &BTreeSet<ChunkId>,
    ) -> bool {
        self.chunks.iter().all(|id| {
            let count = if hot.contains(id) {
                Homes::Five
            } else {
                Homes::Three
            };
            let homes = homes_of(map, *id, count);
            let mut on = on.iter();
            on.all(|node| self.node(*node).has(*id) == homes.contains(node))
        })
    }

    async fn wait(&self, time: Duration) {
        self.env.clock.sleep(time).await;
    }

    async fn until(&self, limit: Duration, goal: &str, is_true: impl Fn() -> bool) -> Duration {
        let start = self.env.clock.instant();
        while !is_true() {
            let waited = self.env.clock.instant() - start;
            assert!(waited < limit, "waited {waited:?} until {goal}");
            self.wait(Duration::from_millis(1)).await;
        }
        self.env.clock.instant() - start
    }

    /// Whether every home of these chunks has them.
    fn all_have(&self, map: &ClusterMap, chunks: &BTreeMap<ChunkId, Bytes>) -> bool {
        let mut homes = chunks
            .keys()
            .flat_map(|id| homes(map, *id).into_iter().map(|home| (home, *id)));
        homes.all(|(home, id)| self.node(home).has(id))
    }

    /// Which of these copies are whole on the disk. No node reads a chunk for this.
    async fn whole_copies(&self, chunk: ChunkId, nodes: &[u64]) -> Vec<u64> {
        for number in nodes {
            self.node(*number).is_asked.set(true);
        }
        let have_looked = || nodes.iter().all(|node| !self.node(*node).is_asked.get());
        self.until(SOON, "the nodes look", have_looked).await;
        let nodes = nodes.iter().copied();
        let whole = nodes.filter(|node| self.node(*node).intact.borrow().contains(&chunk));
        whole.collect()
    }

    /// Damages the copies at the same moment, or as soon as each node runs.
    async fn damage(&self, chunk: ChunkId, nodes: &[u64]) {
        for number in nodes {
            self.node(*number).damage.set(Some(chunk));
        }
        let is_done = || {
            nodes
                .iter()
                .all(|node| self.node(*node).damage.get().is_none())
        };
        self.until(SOON, "the copies are damaged", is_done).await;
    }

    /// The chunks that the nodes were asked for so far, and which node was.
    fn reads(&self) -> Vec<(u64, ChunkId)> {
        self.log.reads.lock().unwrap().clone()
    }

    /// The chunks that this node was asked for.
    fn reads_from(&self, node: u64) -> Vec<ChunkId> {
        let reads = self.reads().into_iter();
        let reads = reads.filter(|(asked, _)| *asked == node);
        reads.map(|(_, id)| id).collect()
    }

    fn questions(&self) -> usize {
        self.log.questions.load(Ordering::Relaxed)
    }

    fn remote(&self, node: u64) -> RemoteChunks {
        let map = Arc::new(KnownMap::new(self.env.clone()));
        map.learn(self.node(node).newest_map.borrow().clone());
        let address = format!("{}:9000", host(node));
        RemoteChunks::new(self.env.clone(), &address, map).unwrap()
    }

    /// Reads the chunk from this node over the network, which checks its hash.
    async fn read(&self, node: u64, id: ChunkId) -> Result<Bytes, StoreError> {
        self.remote(node).get(id).await
    }
}
