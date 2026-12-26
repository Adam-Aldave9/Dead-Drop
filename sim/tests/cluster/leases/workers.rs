use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    error::Error,
    future::{pending, poll_fn},
    io::ErrorKind,
    num::NonZeroUsize,
    path::Path,
    pin::pin,
    rc::Rc,
    sync::{Arc, Mutex},
    task::{Poll, Waker},
    time::Duration,
};

use reel_env::{
    Env,
    sim::{Fault as DiskFault, SimDisk},
};
use reel_meta::{JobState, RemoteGroup};
use reel_rpc::{ClusterChunks, KnownMap};
use reel_sim::millis;
use reel_types::{
    JobReport, Jobs, LeaseToken, LeasedJob, NodeId, Progress, Reply, ReportAnswer, RequestId, Task,
    ToolVersion, WorkerId,
};
use reel_worker::{JobFolders, Worker};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tracing::subscriber::{NoSubscriber, with_default};
use turmoil::Sim;

use super::{
    fake_tools::{FakeTools, Fates},
    ledger::Ledger,
};
use crate::nodes::{Node, addresses, host};

const JOBS_AT_ONCE: NonZeroUsize = NonZeroUsize::new(2).unwrap();
const POLL: Duration = Duration::from_millis(20);
const FOLDER: &str = "/work";

/// Counted from 0.
pub type Number = usize;

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Trouble {
    /// It dies, and after this long another one starts in its place.
    Kill(#[serde(with = "millis")] Duration),
    /// The same, but it is asked to stop, and gives back its jobs first.
    Stop(#[serde(with = "millis")] Duration),
    /// It stands still for this long, and does not notice.
    Freeze(#[serde(with = "millis")] Duration),
    /// It cannot reach any node.
    CutOff(#[serde(with = "millis")] Duration),
    /// It cannot reach the node that leads at that moment.
    HideFromLeader(#[serde(with = "millis")] Duration),
}

impl Trouble {
    pub fn lasts(self) -> Duration {
        match self {
            Self::Kill(lasts)
            | Self::Stop(lasts)
            | Self::Freeze(lasts)
            | Self::CutOff(lasts)
            | Self::HideFromLeader(lasts) => lasts,
        }
    }
}

/// How the tools of all workers behave.
#[derive(Debug, Clone, Copy)]
pub struct Tools {
    pub fates: Fates,
    /// In milliseconds.
    pub fastest: u64,
    pub slowest: u64,
    pub failures: u64,
}

pub struct WorkerHost {
    /// Of the worker that started last.
    pub id: Cell<Option<WorkerId>>,
    host: String,
    env: Env,
    disk: SimDisk,
    tools: Tools,
    /// What it is built for, from its next start on.
    pub tool: RefCell<ToolVersion>,
    down: Cell<Duration>,
    is_frozen: Cell<bool>,
    thawed: RefCell<Option<Waker>>,
    /// A new one for each worker, or the next one could stop for the last.
    stops: RefCell<Rc<Notify>>,
    has_stopped: Cell<bool>,
    pub reports: Arc<Reports>,
    failure: RefCell<Option<String>>,
}

/// What a worker and the leader say about its jobs. A test can hold the reports back on their way.
#[derive(Default)]
pub struct Reports {
    are_held: Mutex<bool>,
    made: Mutex<Vec<JobReport>>,
    asked: Mutex<BTreeMap<RequestId, u32>>,
    leased: Mutex<Vec<(LeaseToken, u32)>>,
}

impl Reports {
    pub fn hold(&self, are_held: bool) {
        *self.are_held.lock().unwrap() = are_held;
    }

    /// All that the worker has begun to send, each of them once.
    pub fn made(&self) -> Vec<JobReport> {
        self.made.lock().unwrap().clone()
    }

    /// The leases that the worker knows of, each with how often it had to ask.
    pub fn leased(&self) -> Vec<(LeaseToken, u32)> {
        self.leased.lock().unwrap().clone()
    }
}

struct Watched {
    env: Env,
    group: Arc<RemoteGroup>,
    reports: Arc<Reports>,
}

impl Jobs for Watched {
    fn keep_leases(
        &self,
        worker: WorkerId,
        tool: ToolVersion,
        tokens: BTreeSet<LeaseToken>,
    ) -> Reply<'_, BTreeSet<LeaseToken>> {
        self.group.keep_leases(worker, tool, tokens)
    }

    fn ask(
        &self,
        request_id: RequestId,
        worker: WorkerId,
        tool: ToolVersion,
    ) -> Reply<'_, Option<LeasedJob>> {
        Box::pin(async move {
            let times = {
                let mut asked = self.reports.asked.lock().unwrap();
                let times = asked.entry(request_id).or_default();
                *times += 1;
                *times
            };
            let leased = self.group.ask(request_id, worker, tool).await?;
            if let Some(leased) = &leased {
                let mut known = self.reports.leased.lock().unwrap();
                known.push((leased.token, times));
            }
            Ok(leased)
        })
    }

    fn report(&self, request_id: RequestId, report: JobReport) -> Reply<'_, ReportAnswer> {
        let mut made = self.reports.made.lock().unwrap();
        if !made.contains(&report) {
            made.push(report.clone());
        }
        Box::pin(async move {
            while *self.reports.are_held.lock().unwrap() {
                self.env.clock.sleep(POLL).await;
            }
            self.group.report(request_id, report).await
        })
    }
}

impl WorkerHost {
    async fn live(&self) -> ! {
        self.env.clock.sleep(self.down.get()).await;
        if let Err(error) = self.work().await {
            let failure = format!("{} stopped by itself: {error:?}", self.host);
            self.failure.replace(Some(failure));
        } else {
            self.has_stopped.set(true);
        }
        pending().await
    }

    async fn work(&self) -> Result<(), Box<dyn Error>> {
        let env = &self.env;
        let map = Arc::new(KnownMap::new(env.clone()));
        let group = RemoteGroup::new(env.clone(), &addresses(), Arc::clone(&map))?;
        let group = Arc::new(group);
        match env.disk.create_dir(Path::new(FOLDER)) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            created => created?,
        }
        let tools = FakeTools {
            env: env.clone(),
            version: self.tool.borrow().clone(),
            fates: self.tools.fates,
            takes: self.tools.fastest..self.tools.slowest,
            failures: self.tools.failures,
        };
        let jobs = Watched {
            env: env.clone(),
            group: Arc::clone(&group),
            reports: Arc::clone(&self.reports),
        };
        let worker = Worker::new(
            env.clone(),
            Arc::new(jobs),
            Arc::new(ClusterChunks::new(env.clone(), map)),
            Arc::new(tools),
            JobFolders::open(env.clone(), FOLDER.into()).await?,
        );
        self.id.set(Some(worker.id()));
        let stops = Rc::clone(&self.stops.borrow());
        let mut working = pin!(async {
            tokio::select! {
                never = group.keep_asking_for_news() => never,
                () = worker.run(JOBS_AT_ONCE, stops.notified()) => {}
            }
        });
        poll_fn(|context| {
            if self.is_frozen.get() {
                self.thawed.replace(Some(context.waker().clone()));
                return Poll::Pending;
            }
            working.as_mut().poll(context)
        })
        .await;
        Ok(())
    }

    pub fn freeze(&self) {
        self.is_frozen.set(true);
    }

    pub fn thaw(&self) {
        self.is_frozen.set(false);
        if let Some(waker) = self.thawed.take() {
            waker.wake();
        }
    }
}

/// The workers of a cluster, what is wrong with them at the moment, and what the log says about
/// their jobs.
pub struct Workers {
    pub hosts: Vec<Rc<WorkerHost>>,
    pub ledger: Rc<RefCell<Ledger>>,
    frozen: BTreeMap<Number, Duration>,
    stopping: BTreeMap<Number, Duration>,
    /// Until when a worker and a node cannot reach each other.
    cuts: Vec<(Number, NodeId, Duration)>,
}

impl Workers {
    pub fn start(sim: &mut Sim<'_>, seed: u64, count: Number, tools: Tools) -> Self {
        let hosts = (0..count).map(|number| {
            let disk = SimDisk::new();
            let env = Env::simulated(seed.rotate_left(48) ^ (100 + number as u64), disk.clone());
            let worker = Rc::new(WorkerHost {
                id: Cell::default(),
                host: format!("worker-{number}"),
                env,
                disk,
                tools,
                tool: RefCell::new(ToolVersion::current()),
                down: Cell::default(),
                is_frozen: Cell::default(),
                thawed: RefCell::default(),
                stops: RefCell::default(),
                has_stopped: Cell::default(),
                reports: Arc::default(),
                failure: RefCell::default(),
            });
            let living = Rc::clone(&worker);
            sim.host(&*worker.host, move || {
                let worker = Rc::clone(&living);
                async move { worker.live().await }
            });
            worker
        });
        Self {
            hosts: hosts.collect(),
            ledger: Rc::default(),
            frozen: BTreeMap::new(),
            stopping: BTreeMap::new(),
            cuts: Vec::new(),
        }
    }

    pub fn inject(
        &mut self,
        sim: &mut Sim<'_>,
        nodes: &[Rc<Node>],
        number: Number,
        trouble: Trouble,
    ) {
        let until = sim.elapsed() + trouble.lasts();
        match trouble {
            Trouble::Kill(down) => self.kill(sim, nodes, number, down),
            Trouble::Stop(down) => {
                self.stopping.insert(number, down);
                self.hosts[number].stops.borrow().notify_one();
            }
            Trouble::Freeze(_) => {
                self.hosts[number].freeze();
                self.frozen.insert(number, until);
            }
            Trouble::CutOff(_) => {
                let cuts = nodes.iter().map(|node| (number, node.id, until));
                self.cut(sim, cuts.collect());
            }
            Trouble::HideFromLeader(_) => {
                let leader = nodes.iter().find(|node| node.leads());
                let cuts = leader.map(|leader| (number, leader.id, until));
                self.cut(sim, cuts.into_iter().collect());
            }
        }
    }

    /// One that makes a part of a video of which another part of the same size is done. If it takes
    /// much longer from now on, an idle worker gets the part as well.
    pub fn one_with_a_last_part(&self, nodes: &[Rc<Node>]) -> Option<Number> {
        let leader = nodes.iter().find(|node| node.leads())?;
        let state = leader.state()?;
        let videos = state.videos();
        let worker = state.jobs().find_map(|queued| {
            let JobState::Running { lease, .. } = &queued.state else {
                return None;
            };
            let Task::Part { quality, .. } = &queued.job.task else {
                return None;
            };
            let mut videos = videos.iter();
            let video = videos.find(|video| video.original.id() == queued.job.original)?;
            let has_others = match &state.processing(video.id)?.progress {
                Progress::Planned(planned) => planned.parts.contains_key(quality),
                Progress::Unplanned | Progress::Refused(_) => false,
            };
            has_others.then_some(lease.worker)
        })?;
        let mut hosts = self.hosts.iter();
        hosts.position(|host| host.id.get() == Some(worker))
    }

    /// Call this after every step.
    pub fn step(&mut self, sim: &mut Sim<'_>, nodes: &[Rc<Node>]) {
        let now = sim.elapsed();
        self.ledger.borrow_mut().read(nodes);
        for number in 0..self.hosts.len() {
            let worker = Rc::clone(&self.hosts[number]);
            if let Some(failure) = worker.failure.take() {
                panic!("{failure}");
            }
            if worker.has_stopped.get() {
                let down = self.stopping.remove(&number).unwrap();
                self.kill(sim, nodes, number, down);
            }
            if self.frozen.get(&number).is_some_and(|until| *until <= now) {
                self.frozen.remove(&number);
                worker.thaw();
            }
        }
        let over: Vec<_> = self.cuts.extract_if(.., |cut| cut.2 <= now).collect();
        for (number, node, _) in over {
            if !self.is_cut(number, node) {
                self.repair_link(sim, number, node);
            }
        }
    }

    /// Call this right before a node dies. A cut that lasts for no time ends with the next step.
    pub fn lose(&mut self, sim: &Sim<'_>, node: NodeId, lasts: Duration) {
        let until = sim.elapsed() + lasts;
        let cuts = (0..self.hosts.len()).map(|number| (number, node, until));
        self.cut(sim, cuts.collect());
    }

    fn cut(&mut self, sim: &Sim<'_>, cuts: Vec<(Number, NodeId, Duration)>) {
        for (number, node, _) in &cuts {
            let (worker, node) = (&*self.hosts[*number].host, host(*node));
            sim.partition_oneway(worker, &*node);
            sim.partition_oneway(&*node, worker);
        }
        self.cuts.extend(cuts);
    }

    fn is_cut(&self, number: Number, node: NodeId) -> bool {
        let mut cuts = self.cuts.iter();
        cuts.any(|(cut_off, from, _)| (*cut_off, *from) == (number, node))
    }

    fn repair_link(&self, sim: &Sim<'_>, number: Number, node: NodeId) {
        let (worker, node) = (&*self.hosts[number].host, host(node));
        sim.repair_oneway(worker, &*node);
        sim.repair_oneway(&*node, worker);
    }

    fn kill(&mut self, sim: &mut Sim<'_>, nodes: &[Rc<Node>], number: Number, down: Duration) {
        let worker = Rc::clone(&self.hosts[number]);
        worker.down.set(down);
        worker.has_stopped.set(false);
        worker.is_frozen.set(false);
        worker.stops.take();
        self.frozen.remove(&number);
        self.stopping.remove(&number);
        // Like the nodes, it leaves without a word, and without another change to its disk. The next
        // step ends the cuts.
        worker.disk.break_after(0, DiskFault::Stop);
        let cuts = nodes.iter().map(|node| (number, node.id, sim.elapsed()));
        self.cut(sim, cuts.collect());
        with_default(NoSubscriber::default(), || sim.bounce(&*worker.host));
        worker.disk.repair();
    }
}
