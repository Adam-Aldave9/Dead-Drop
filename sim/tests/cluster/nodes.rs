use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    convert::Infallible,
    error::Error,
    future::pending,
    io::ErrorKind,
    net::Ipv4Addr,
    path::Path,
    pin::Pin,
    rc::Rc,
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use futures_util::{Stream, stream};
use reel_env::{
    Connection, Env, Listener,
    sim::{Fault as DiskFault, SimDisk},
};
use reel_meta::{GroupMetadata, Mistake, RaftMetadata, RaftSettings};
use reel_rpc::Services;
use reel_sim::CrashKind;
use reel_types::{ChunkId, Chunks, NodeId, Reply};
use tokio::{
    sync::{mpsc, oneshot},
    task::spawn_local,
};
use tracing::subscriber::{NoSubscriber, with_default};
use turmoil::Sim;

use crate::faults::{Crash, Event, Fault};

pub const NODES: [NodeId; 3] = [NodeId::new(1), NodeId::new(2), NodeId::new(3)];

const PORT: u16 = 9000;
const DATA_DIR: &str = "/data";
/// Few enough for restarts and slow nodes to need them.
const SNAPSHOT_EVERY: u64 = 20;
const USUAL_DELAY: Duration = Duration::from_millis(20);
const QUESTIONS_AT_ONCE: usize = 16;

fn host(node: NodeId) -> String {
    format!("node-{node}")
}

/// What a client can reach of a node that runs.
pub struct Running {
    pub group: GroupMetadata,
    pub metadata: Arc<RaftMetadata>,
}

type Question = Box<dyn FnOnce(Rc<Running>) -> Pin<Box<dyn Future<Output = ()>>>>;

pub struct Node {
    pub id: NodeId,
    env: Env,
    disk: SimDisk,
    mistake: Option<Mistake>,
    down: Cell<Duration>,
    /// Closed while the node is down.
    questions: RefCell<Option<mpsc::Sender<Question>>>,
    after_disk_job: Cell<Option<Crash>>,
    disk_jobs_cut_short: Cell<usize>,
    failure: RefCell<Option<String>>,
}

impl Node {
    fn new(id: NodeId, seed: u64, mistake: Option<Mistake>) -> Self {
        let disk = SimDisk::new();
        Self {
            id,
            env: Env::simulated(seed.rotate_left(32) ^ id.get(), disk.clone()),
            disk,
            mistake,
            down: Cell::default(),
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

    pub fn disk_jobs_cut_short(&self) -> usize {
        self.disk_jobs_cut_short.get() + usize::from(self.disk.fault_reached())
    }

    async fn live(&self) -> ! {
        self.env.clock.sleep(self.down.get()).await;
        let Err(error) = self.serve().await;
        if !self.disk.fault_reached() {
            let failure = format!("node {} stopped by itself: {error:?}", self.id);
            self.failure.replace(Some(failure));
        }
        pending().await
    }

    async fn serve(&self) -> Result<Infallible, Box<dyn Error>> {
        match self.env.disk.create_dir(Path::new(DATA_DIR)) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            created => created?,
        }
        self.env.disk.sync_dir(Path::new("/"))?;
        let metadata = Arc::new(self.open().await?);
        let listener = self
            .env
            .network
            .listen((Ipv4Addr::UNSPECIFIED, PORT).into());
        let services = Services {
            chunks: Arc::new(NoChunks),
            metadata: Arc::clone(&metadata) as Arc<_>,
            raft: Arc::clone(&metadata) as Arc<_>,
        };
        tokio::spawn(reel_rpc::serve(
            accept(listener.await?),
            services,
            pending(),
        ));

        let running = Rc::new(Running {
            group: GroupMetadata::new(Arc::clone(&metadata))?,
            metadata: Arc::clone(&metadata),
        });
        let (sender, mut questions) = mpsc::channel::<Question>(QUESTIONS_AT_ONCE);
        self.questions.replace(Some(sender));
        let answer = async {
            while let Some(question) = questions.recv().await {
                spawn_local(question(Rc::clone(&running)));
            }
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
            () = answer => Err("nobody can ask any more".into()),
        }
    }

    async fn open(&self) -> Result<RaftMetadata, Box<dyn Error>> {
        let settings = RaftSettings {
            node_id: self.id,
            nodes: NODES
                .map(|node| (node, format!("{}:{PORT}", host(node))))
                .into(),
            snapshot_every: SNAPSHOT_EVERY,
        };
        let (env, folder) = (self.env.clone(), DATA_DIR.into());
        Ok(match self.mistake {
            None => RaftMetadata::open(env, folder, settings).await?,
            Some(mistake) => {
                RaftMetadata::open_with_mistake(env, folder, settings, mistake).await?
            }
        })
    }
}

struct NoChunks;

impl Chunks for NoChunks {
    fn put(&self, _: ChunkId, _: Bytes) -> Reply<'_, ()> {
        Box::pin(pending())
    }

    fn get(&self, _: ChunkId) -> Reply<'_, Bytes> {
        Box::pin(pending())
    }

    fn confirm(&self, _: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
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

/// The three nodes, their network, and what is wrong with either at the moment.
pub struct Cluster {
    pub nodes: Vec<Rc<Node>>,
    cuts: Vec<Cut>,
    delays: Vec<Delay>,
    cut_links: BTreeSet<(NodeId, NodeId)>,
}

impl Cluster {
    pub fn start(sim: &mut Sim<'_>, seed: u64, mistake: Option<Mistake>) -> Self {
        let nodes = NODES.map(|id| Rc::new(Node::new(id, seed, mistake)));
        for node in &nodes {
            let living = Rc::clone(node);
            sim.host(host(node.id), move || {
                let node = Rc::clone(&living);
                async move { node.live().await }
            });
        }
        Self {
            nodes: nodes.into(),
            cuts: Vec::new(),
            delays: Vec::new(),
            cut_links: BTreeSet::new(),
        }
    }

    fn node(&self, id: NodeId) -> Rc<Node> {
        Rc::clone(self.nodes.iter().find(|node| node.id == id).unwrap())
    }

    pub fn inject(&mut self, sim: &mut Sim<'_>, fault: &Fault) {
        let until = fault.end();
        match &fault.event {
            Event::Crash { node, crash } => self.crash(sim, &self.node(*node), *crash),
            Event::CrashInDiskJob { node, calls, crash } => {
                let node = self.node(*node);
                node.after_disk_job.set(Some(*crash));
                node.disk.break_after(*calls, DiskFault::Stop);
            }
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
        }
        self.set_links(sim);
    }

    /// Call this after every step.
    pub fn watch(&mut self, sim: &mut Sim<'_>) {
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
        let (now, before) = (sim.elapsed(), self.cuts.len() + self.delays.len());
        self.cuts.retain(|cut| cut.until > now);
        self.delays.retain(|delay| delay.until > now);
        if self.cuts.len() + self.delays.len() != before {
            self.set_links(sim);
        }
    }

    /// Nothing breaks after this, though a node may still be away for a moment.
    pub fn end_faults(&mut self) {
        for node in &self.nodes {
            node.after_disk_job.take();
            node.disk.repair();
        }
    }

    fn crash(&mut self, sim: &mut Sim<'_>, node: &Node, crash: Crash) {
        node.down.set(crash.down);
        node.questions.take();
        node.after_disk_job.take();
        // redb would otherwise save its state while the node is dropped.
        node.disk.break_after(0, DiskFault::Stop);
        // tokio closes the connections of a dead node in an order that no seed controls, so
        // neither the others nor the trace hear of it. The others notice once they send something.
        let links: Vec<_> = NODES
            .into_iter()
            .filter(|other| *other != node.id)
            .flat_map(|other| [(node.id, other), (other, node.id)])
            .collect();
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

        for (one, other) in [(0, 1), (0, 2), (1, 2)].map(|(a, b)| (NODES[a], NODES[b])) {
            let delays = self.delays.iter();
            let here = delays.filter(|delay| [(one, other), (other, one)].contains(&delay.nodes));
            let longest = here.map(|delay| delay.up_to).max();
            let longest = longest.unwrap_or(USUAL_DELAY);
            sim.set_link_max_message_latency(host(one), host(other), longest);
        }
    }
}
