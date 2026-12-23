//! The real `reel put` uploads a file while the node crashes again and again.
//!
//! A seed draws a list of crashes, and the run then follows that list. To choose the seeds,
//! set `REEL_SEEDS` to one of them or to a range, such as `7` or `1000..2000`.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    env,
    future::pending,
    ops::Range,
    panic::{AssertUnwindSafe, catch_unwind},
    rc::Rc,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use reel_env::{
    Env,
    sim::{Fault, SimDisk},
};
use reel_types::{
    ChunkId,
    api::{MissingParts, VideoInfo, VideoList},
};
use turmoil::Sim;

use crate::{
    NO_LIMIT, chunk_path,
    client::{Client, original},
    config, create_data_dir, file,
    put::{Cli, part_number},
    watched::Exchanges,
};

const PART: u32 = 4_096;
/// 25 different parts, the last of them short. That is enough for several crashes to come
/// before the last one is stored.
const SIZE: usize = 100_000;
const BLOCK: u64 = 512;
const DEFAULT_SEEDS: Range<u64> = 0..50;
/// A node lives this long if its crash waits for a disk call that never comes. The CLI
/// pauses for at most five seconds.
const LONGEST_LIFE: Duration = Duration::from_secs(8);
/// turmoil's own default.
const LONGEST_DELAY: Duration = Duration::from_millis(100);

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    /// The disk keeps what was not synced.
    Kill,
    /// The disk loses the names that were not synced, and any part of the data.
    PowerCut,
}

#[derive(Debug, Clone, Copy)]
enum Moment {
    After(Duration),
    /// In the middle of a disk job, after this many calls of the start.
    WhileStarting(u64),
    /// In the middle of a disk job, after this many calls for requests.
    WhileServing(u64),
    /// The same, but counted from when the CLI asks to commit and every part is stored.
    /// A kill can then keep the video, although the CLI never hears of it.
    WhileCommitting(u64),
}

#[derive(Debug, Clone, Copy)]
struct Crash {
    moment: Moment,
    kind: Kind,
    /// How long the node then stays away.
    down: Duration,
}

fn draw_crashes(seed: u64) -> Vec<Crash> {
    let env = Env::simulated(seed, SimDisk::new());
    let draw = |range: Range<u64>| {
        range.start + u64::from_le_bytes(env.random_bytes()) % (range.end - range.start)
    };
    let crash = |_| Crash {
        moment: match draw(0..5) {
            0 => Moment::After(Duration::from_millis(draw(0..6_000))),
            1 => Moment::WhileStarting(draw(0..850)),
            2 => Moment::WhileCommitting(draw(0..12)),
            _ => Moment::WhileServing(draw(0..100)),
        },
        // Every run ends with a power cut, so kills need more of the other places.
        kind: [Kind::Kill, Kind::Kill, Kind::PowerCut][draw(0..3) as usize],
        down: Duration::from_millis(draw(0..2_000)),
    };
    (0..draw(3..9)).map(crash).collect()
}

struct Node {
    env: Env,
    disk: SimDisk,
    parts: Vec<ChunkId>,
    /// Everything that the CLI has heard from the node.
    exchanges: Exchanges,
    down: Cell<Duration>,
    fault_while_starting: Cell<Option<u64>>,
    started: Cell<bool>,
}

impl Node {
    async fn live(&self) -> ! {
        self.env.clock.sleep(self.down.get()).await;
        self.check_promised_parts();
        create_data_dir(&self.env);
        if let Some(calls) = self.fault_while_starting.take() {
            self.disk.break_after(calls, Fault::Stop);
        }
        self.started.set(true);
        let result = reeld::run(self.env.clone(), config(NO_LIMIT, PART), pending()).await;
        assert!(self.disk.fault_reached(), "the node gave up: {result:?}");
        pending().await
    }

    /// The parts that the node has acknowledged or confirmed.
    fn promised_parts(&self) -> BTreeSet<usize> {
        let mut promised = BTreeSet::new();
        for exchange in &*self.exchanges.lock().unwrap() {
            let exchange = exchange.lock().unwrap();
            let request = &exchange.request;
            match (part_number(request), exchange.answer()) {
                (_, None | Some((500, _))) => {}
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
                // This includes 404, which would mean that the node forgot an upload.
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

    fn check_promised_parts(&self) {
        for part in self.promised_parts() {
            let hash = self.parts[part];
            let read = || {
                let file = self.env.disk.open(&chunk_path(hash))?;
                let mut data = vec![0; file.size()? as usize];
                file.read_at(0, &mut data)?;
                std::io::Result::Ok(data)
            };
            let kept = read().is_ok_and(|data| ChunkId::of(&data) == hash);
            assert!(kept, "part {part} was promised, but is lost");
        }
    }

    /// Runs the node until its next crash. Returns whether a disk job was cut short.
    fn run_until(&self, crash: Crash, sim: &mut Sim<'_>) -> bool {
        if let Moment::WhileStarting(calls) = crash.moment {
            self.fault_while_starting.set(Some(calls));
        }
        while !self.started.get() {
            sim.step().unwrap();
        }
        let mut limit = LONGEST_LIFE;
        match crash.moment {
            Moment::After(time) => limit = time,
            Moment::WhileStarting(_) | Moment::WhileCommitting(_) => {}
            Moment::WhileServing(calls) => self.disk.break_after(calls, Fault::Stop),
        }
        let end = sim.elapsed() + limit;
        let mut commits = self.count_commits();
        while sim.elapsed() < end && !self.disk.fault_reached() {
            sim.step().unwrap();
            if let Moment::WhileCommitting(calls) = crash.moment
                && self.count_commits() > commits
            {
                commits = self.count_commits();
                if self.promised_parts().len() == self.parts.len() {
                    self.disk.break_after(calls, Fault::Stop);
                }
            }
        }
        self.disk.fault_reached()
    }

    fn crash(&self, kind: Kind, down: Duration, sim: &mut Sim<'_>) {
        self.started.set(false);
        self.down.set(down);
        // redb would otherwise save its state while the node is dropped.
        self.disk.break_after(0, Fault::Stop);
        // tokio drops the open connections in an order that no seed controls. It makes no
        // difference if the CLI hears of all of them at once.
        sim.set_link_latency("cli", "node", Duration::ZERO);
        if kind == Kind::PowerCut {
            sim.crash("node");
        }
        sim.bounce("node");
        sim.set_link_max_message_latency("cli", "node", LONGEST_DELAY);
        self.disk.repair();
    }
}

#[derive(Debug, Default, PartialEq)]
struct Run {
    trace: Vec<String>,
    disk_jobs_cut_short: usize,
}

fn run(seed: u64, crashes: &[Crash]) -> Run {
    let mut builder = reel_sim::builder(seed);
    builder.simulation_duration(Duration::from_secs(600));
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();

    let data = file(SIZE);
    let cli = Cli::seeded(!seed);
    let disk = SimDisk::new();
    let node = Rc::new(Node {
        env: Env::simulated(seed.rotate_left(32) ^ 1, disk.clone()),
        disk,
        parts: data.chunks(PART as usize).map(ChunkId::of).collect(),
        exchanges: cli.exchanges.clone(),
        down: Cell::default(),
        fault_while_starting: Cell::default(),
        started: Cell::default(),
    });
    let living = Rc::clone(&node);
    sim.host("node", move || {
        let node = Rc::clone(&living);
        async move { node.live().await }
    });
    let video = Rc::new(RefCell::new(None::<VideoInfo>));
    let output = Rc::clone(&video);
    sim.client("cli", async move {
        cli.edit(0, &file(SIZE));
        let video = cli.put().await?;
        *output.borrow_mut() = Some(video);
        Ok(())
    });

    let mut run = Run::default();
    for crash in crashes {
        let cut_short = node.run_until(*crash, &mut sim);
        run.disk_jobs_cut_short += usize::from(cut_short);
        let (time, promised) = (sim.elapsed(), node.promised_parts());
        run.trace
            .push(format!("{time:?} {crash:?} {cut_short} {promised:?}"));
        node.crash(crash.kind, crash.down, &mut sim);
    }
    while video.borrow().is_none() {
        sim.step().unwrap();
    }

    // Whatever is only in memory by now would be lost.
    node.crash(Kind::PowerCut, Duration::ZERO, &mut sim);
    let video = video.take().unwrap();
    run.trace.push(format!("{:?} {video:?}", sim.elapsed()));
    let client = Client::new();
    sim.client("viewer", async move {
        client.wait(1).await;
        let list: VideoList = client.get("/v1/videos").await.json();
        assert_eq!(list.videos, std::slice::from_ref(&video));
        assert!(client.get(&original(video.id)).await.body == data);
        Ok(())
    });
    sim.run().unwrap();

    for exchange in &*node.exchanges.lock().unwrap() {
        let exchange = exchange.lock().unwrap();
        let answer = exchange.answer();
        let answer = answer.map(|(status, body)| (status, String::from_utf8_lossy(body)));
        run.trace.push(format!("{} {answer:?}", exchange.request));
    }
    run
}

fn chosen_seeds() -> Vec<u64> {
    if let Ok(chosen) = env::var("REEL_SEEDS") {
        return match chosen.split_once("..") {
            Some((first, end)) => (first.parse().unwrap()..end.parse().unwrap()).collect(),
            None => vec![chosen.parse().unwrap()],
        };
    }
    let saved = include_str!("../../seeds.txt").lines();
    let saved = saved.filter(|line| !line.starts_with('#'));
    let saved = saved.map(|line| line.split_whitespace().next().unwrap().parse().unwrap());
    saved.chain(DEFAULT_SEEDS).collect()
}

#[test]
fn an_upload_survives_crashes_at_random_moments() {
    let seeds = chosen_seeds();
    let next = AtomicUsize::new(0);
    let failed = Mutex::new(BTreeSet::new());
    let disk_jobs_cut_short = AtomicUsize::new(0);
    thread::scope(|scope| {
        for _ in 0..thread::available_parallelism().map_or(1, usize::from) {
            scope.spawn(|| {
                while let Some(&seed) = seeds.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let crashes = draw_crashes(seed);
                    match catch_unwind(AssertUnwindSafe(|| run(seed, &crashes))) {
                        Ok(run) => {
                            let cut_short = run.disk_jobs_cut_short;
                            disk_jobs_cut_short.fetch_add(cut_short, Ordering::Relaxed);
                        }
                        Err(_) => {
                            eprintln!("seed {seed} failed with {crashes:#?}");
                            failed.lock().unwrap().insert(seed);
                        }
                    }
                }
            });
        }
    });
    let failed = failed.into_inner().unwrap();
    assert!(failed.is_empty(), "failed seeds: {failed:?}");
    let cut_short = disk_jobs_cut_short.into_inner();
    println!("{} seeds cut {cut_short} disk jobs short", seeds.len());
    assert!(seeds.len() < 50 || cut_short > seeds.len(), "{cut_short}");
}

#[test]
fn a_seed_always_gives_the_same_run() {
    for seed in 0..10 {
        let crashes = draw_crashes(seed);
        assert_eq!(run(seed, &crashes), run(seed, &crashes));
    }
    assert_ne!(run(0, &draw_crashes(0)), run(1, &draw_crashes(1)));
}
