//! The real `reel put` uploads a file while one node after another crashes.
//!
//! A seed draws a list of crashes, and the run then follows that list.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    future::pending,
    rc::Rc,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use reel_env::sim::Fault;
use reel_sim::{
    CrashKind,
    dice::Dice,
    millis,
    runs::{self, Run},
};
use reel_types::{
    ChunkId,
    api::{MissingParts, VideoInfo},
};
use serde::{Deserialize, Serialize};
use tracing::subscriber::{NoSubscriber, with_default};
use turmoil::Sim;

use crate::{
    Machine, NO_LIMIT, NODES, builder, chunk_path,
    client::{Client, original},
    config, create_data_dir, file,
    put::{Cli, part_number},
    watched::Exchanges,
};

const PART: u32 = 4_096;
/// 98 different parts, the last of them short. That is enough for several crashes to come
/// before the last one is stored.
const SIZE: usize = 400_000;
const BLOCK: u64 = 512;
/// A node lives this long if its crash waits for a disk call that never comes. The CLI
/// pauses for at most five seconds.
const LONGEST_LIFE: Duration = Duration::from_secs(8);
/// Between the CLI and the nodes, so that an upload takes long enough.
const SLOW_LINK: Duration = Duration::from_millis(100);
const SAFE_COPIES: usize = 2;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Moment {
    After(#[serde(with = "millis")] Duration),
    /// In the middle of a disk job, after this many calls of the start.
    WhileStarting(u64),
    /// In the middle of a disk job, after this many calls for requests.
    WhileServing(u64),
    /// The same, but counted from when the CLI asks to commit and every part is stored.
    /// A kill can then keep the video, although the CLI never hears of it.
    WhileCommitting(u64),
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct Crash {
    /// Counts from zero.
    node: usize,
    moment: Moment,
    kind: CrashKind,
    /// How long the node then stays away.
    #[serde(with = "millis")]
    down: Duration,
}

fn draw_crashes(seed: u64) -> Vec<Crash> {
    let dice = Dice::new(seed);
    let crash = |_| Crash {
        node: dice.number(0..NODES.len() as u64) as usize,
        moment: match dice.number(0..5) {
            0 => Moment::After(dice.millis(0..3_000)),
            1 => Moment::WhileStarting(dice.number(0..850)),
            2 => Moment::WhileCommitting(dice.number(0..12)),
            _ => Moment::WhileServing(dice.number(0..100)),
        },
        // Every run ends with a power cut, so kills need more of the other places.
        kind: *dice.pick(&[CrashKind::Kill, CrashKind::Kill, CrashKind::PowerCut]),
        down: dice.millis(0..2_000),
    };
    (0..dice.number(3..9)).map(crash).collect()
}

struct Node {
    number: usize,
    machine: Machine,
    parts: Rc<[ChunkId]>,
    down: Cell<Duration>,
    fault_while_starting: Cell<Option<u64>>,
    started: Cell<bool>,
    /// The parts that it had after its last power cut, so it may never lose them.
    synced: RefCell<BTreeSet<usize>>,
    lost_power: Cell<bool>,
}

impl Node {
    async fn live(&self) -> ! {
        let Machine { env, disk, .. } = &self.machine;
        env.clock.sleep(self.down.get()).await;
        self.check_synced_parts();
        create_data_dir(env);
        if let Some(calls) = self.fault_while_starting.take() {
            disk.break_after(calls, Fault::Stop);
        }
        self.started.set(true);
        let config = config(self.number, NO_LIMIT, PART);
        let result = reeld::run(env.clone(), config, pending()).await;
        assert!(disk.fault_reached(), "the node gave up: {result:?}");
        pending().await
    }

    fn check_synced_parts(&self) {
        let has = |part: &usize| {
            let hash = self.parts[*part];
            let read = || {
                let file = self.machine.env.disk.open(&chunk_path(hash))?;
                let mut data = vec![0; file.size()? as usize];
                file.read_at(0, &mut data)?;
                std::io::Result::Ok(data)
            };
            read().is_ok_and(|data| ChunkId::of(&data) == hash)
        };
        let found: BTreeSet<_> = (0..self.parts.len()).filter(has).collect();
        let lost: Vec<_> = self.synced.borrow().difference(&found).copied().collect();
        assert!(lost.is_empty(), "{} lost {lost:?}", NODES[self.number]);
        if self.lost_power.get() {
            self.synced.replace(found);
        }
    }
}

struct Cluster {
    nodes: [Rc<Node>; 3],
    parts: Rc<[ChunkId]>,
    /// Everything that the CLI has heard from the nodes.
    exchanges: Exchanges,
}

impl Cluster {
    fn start(sim: &mut Sim<'_>, seed: u64, parts: Rc<[ChunkId]>, exchanges: Exchanges) -> Self {
        let nodes = [0, 1, 2].map(|number| {
            let node = Rc::new(Node {
                number,
                machine: Machine::new(seed.rotate_left(32) ^ (number as u64 + 1)),
                parts: Rc::clone(&parts),
                down: Cell::default(),
                fault_while_starting: Cell::default(),
                started: Cell::default(),
                synced: RefCell::default(),
                lost_power: Cell::default(),
            });
            let living = Rc::clone(&node);
            sim.host(NODES[number], move || {
                let node = Rc::clone(&living);
                async move { node.live().await }
            });
            node
        });
        Self {
            nodes,
            parts,
            exchanges,
        }
    }

    /// The parts that a gateway has acknowledged or confirmed.
    fn promised_parts(&self) -> BTreeSet<usize> {
        let mut promised = BTreeSet::new();
        for exchange in &*self.exchanges.lock().unwrap() {
            let exchange = exchange.lock().unwrap();
            let request = &exchange.request;
            match (part_number(request), exchange.answer()) {
                (_, None | Some((500 | 503, _))) => {}
                (Some(part), Some((200, _))) => {
                    promised.insert(part);
                }
                (None, Some((200, _))) => promised.extend(0..self.parts.len()),
                (None, Some((201, _))) => {}
                (None, Some((409, body))) => {
                    let missing: MissingParts = serde_json::from_slice(body).unwrap();
                    let confirmed = |part: &usize| !missing.missing.contains(&self.parts[*part]);
                    promised.extend((0..self.parts.len()).filter(confirmed));
                }
                // This includes 404, which would mean that the nodes forgot an upload.
                (_, Some((status, _))) => panic!("{status} for {request}"),
            }
        }
        promised
    }

    fn count_commits(&self) -> usize {
        let exchanges = self.exchanges.lock().unwrap();
        let requests = exchanges.iter().map(|exchange| exchange.lock().unwrap());
        requests
            .filter(|exchange| exchange.request.contains("/commit "))
            .count()
    }

    /// Runs the nodes until this crash is due. Returns whether a disk job was cut short.
    fn run_until(&self, crash: Crash, sim: &mut Sim<'_>) -> bool {
        let node = &self.nodes[crash.node];
        let disk = &node.machine.disk;
        if let Moment::WhileStarting(calls) = crash.moment {
            node.fault_while_starting.set(Some(calls));
            if node.started.get() {
                self.crash(node, CrashKind::Kill, Duration::ZERO, sim);
            }
        }
        while !node.started.get() {
            sim.step().unwrap();
        }
        let mut limit = LONGEST_LIFE;
        match crash.moment {
            Moment::After(time) => limit = time,
            Moment::WhileStarting(_) | Moment::WhileCommitting(_) => {}
            Moment::WhileServing(calls) => disk.break_after(calls, Fault::Stop),
        }
        let end = sim.elapsed() + limit;
        let mut commits = self.count_commits();
        while sim.elapsed() < end && !disk.fault_reached() {
            sim.step().unwrap();
            if let Moment::WhileCommitting(calls) = crash.moment
                && self.count_commits() > commits
            {
                commits = self.count_commits();
                if self.promised_parts().len() == self.parts.len() {
                    disk.break_after(calls, Fault::Stop);
                }
            }
        }
        disk.fault_reached()
    }

    /// tokio drops the open connections of a dead node in an order that no seed controls. The
    /// other nodes hear nothing of it until they send something. The CLI hears of all of them at
    /// once, so it makes no difference to it.
    fn crash(&self, node: &Node, kind: CrashKind, down: Duration, sim: &mut Sim<'_>) {
        node.started.set(false);
        node.down.set(down);
        node.lost_power.set(kind == CrashKind::PowerCut);
        // redb would otherwise save its state while the node is dropped.
        node.machine.disk.break_after(0, Fault::Stop);
        let host = NODES[node.number];
        let others = NODES.into_iter().filter(|other| *other != host);
        for other in others.clone() {
            sim.partition(host, other);
        }
        sim.set_link_latency("cli", host, Duration::ZERO);
        with_default(NoSubscriber::default(), || {
            if kind == CrashKind::PowerCut {
                sim.crash(host);
            }
            sim.bounce(host);
        });
        sim.set_link_max_message_latency("cli", host, SLOW_LINK);
        for other in others {
            sim.repair(host, other);
        }
        node.machine.disk.repair();
    }

    /// Leaves only what is synced, and checks that it holds every promise.
    fn cut_all_power(&self, sim: &mut Sim<'_>) {
        for node in &self.nodes {
            self.crash(node, CrashKind::PowerCut, Duration::ZERO, sim);
        }
        while !self.nodes.iter().all(|node| node.started.get()) {
            sim.step().unwrap();
        }
        for part in self.promised_parts() {
            let has = |node: &&Rc<Node>| node.synced.borrow().contains(&part);
            let copies = self.nodes.iter().filter(has).count();
            assert!(copies >= SAFE_COPIES, "part {part} has {copies} copies");
        }
    }
}

#[derive(Debug, Default, PartialEq)]
struct Report {
    trace: Vec<String>,
    disk_jobs_cut_short: usize,
}

fn run(run: &Run<Crash>) -> Report {
    let seed = run.seed;
    let mut builder = builder(seed);
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();

    let data = file(SIZE);
    let cli = Cli::seeded(!seed, &NODES);
    let parts = data.chunks(PART as usize).map(ChunkId::of).collect();
    let cluster = Cluster::start(&mut sim, seed, parts, cli.exchanges.clone());
    let video = Rc::new(RefCell::new(None::<VideoInfo>));
    let output = Rc::clone(&video);
    sim.client("cli", async move {
        cli.edit(0, &file(SIZE));
        let video = cli.put().await?;
        *output.borrow_mut() = Some(video);
        Ok(())
    });

    for node in NODES {
        sim.set_link_max_message_latency("cli", node, SLOW_LINK);
    }

    let mut report = Report::default();
    for crash in &run.faults {
        let cut_short = cluster.run_until(*crash, &mut sim);
        report.disk_jobs_cut_short += usize::from(cut_short);
        let (time, promised) = (sim.elapsed(), cluster.promised_parts());
        report
            .trace
            .push(format!("{time:?} {crash:?} {cut_short} {promised:?}"));
        cluster.crash(&cluster.nodes[crash.node], crash.kind, crash.down, &mut sim);
    }
    while video.borrow().is_none() {
        sim.step().unwrap();
    }

    // Whatever is only in memory by now would be lost.
    cluster.cut_all_power(&mut sim);
    let video = video.take().unwrap();
    report.trace.push(format!("{:?} {video:?}", sim.elapsed()));
    sim.client("viewer", async move {
        Client::new().ready().await;
        for client in NODES.map(Client::of) {
            assert_eq!(client.videos().await, std::slice::from_ref(&video));
            assert!(client.get(&original(video.id)).await.body == data);
        }
        Ok(())
    });
    sim.run().unwrap();

    for exchange in &*cluster.exchanges.lock().unwrap() {
        let exchange = exchange.lock().unwrap();
        let answer = exchange.answer();
        let answer = answer.map(|(status, body)| (status, String::from_utf8_lossy(body)));
        report
            .trace
            .push(format!("{} {answer:?}", exchange.request));
    }
    report
}

#[test]
fn an_upload_survives_crashes_at_random_moments() {
    let disk_jobs_cut_short = AtomicUsize::new(0);
    let runs = runs::check("node", 0..50, draw_crashes, |drawn| {
        disk_jobs_cut_short.fetch_add(run(drawn).disk_jobs_cut_short, Ordering::Relaxed);
    });
    let cut_short = disk_jobs_cut_short.into_inner();
    println!("{runs} runs cut {cut_short} disk jobs short");
    assert!(runs < 50 || cut_short > runs, "{cut_short}");
}

#[test]
fn a_seed_always_gives_the_same_run() {
    let drawn = |seed| Run {
        seed,
        faults: draw_crashes(seed),
    };
    for seed in 0..10 {
        assert_eq!(run(&drawn(seed)), run(&drawn(seed)));
    }
    assert_ne!(run(&drawn(0)), run(&drawn(1)));
}
