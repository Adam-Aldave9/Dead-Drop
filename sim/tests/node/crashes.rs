//! The real `reel put` uploads a file while the node crashes again and again.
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

use reel_env::{
    Env,
    sim::{Fault, SimDisk},
};
use reel_sim::{
    CrashKind,
    dice::Dice,
    millis,
    runs::{self, Run},
};
use reel_types::{
    ChunkId,
    api::{MissingParts, VideoInfo, VideoList},
};
use serde::{Deserialize, Serialize};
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
/// A node lives this long if its crash waits for a disk call that never comes. The CLI
/// pauses for at most five seconds.
const LONGEST_LIFE: Duration = Duration::from_secs(8);
/// turmoil's own default.
const LONGEST_DELAY: Duration = Duration::from_millis(100);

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
    moment: Moment,
    kind: CrashKind,
    /// How long the node then stays away.
    #[serde(with = "millis")]
    down: Duration,
}

fn draw_crashes(seed: u64) -> Vec<Crash> {
    let dice = Dice::new(seed);
    let crash = |_| Crash {
        moment: match dice.number(0..5) {
            0 => Moment::After(dice.millis(0..6_000)),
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

    fn crash(&self, kind: CrashKind, down: Duration, sim: &mut Sim<'_>) {
        self.started.set(false);
        self.down.set(down);
        // redb would otherwise save its state while the node is dropped.
        self.disk.break_after(0, Fault::Stop);
        // tokio drops the open connections in an order that no seed controls. It makes no
        // difference if the CLI hears of all of them at once.
        sim.set_link_latency("cli", "node", Duration::ZERO);
        if kind == CrashKind::PowerCut {
            sim.crash("node");
        }
        sim.bounce("node");
        sim.set_link_max_message_latency("cli", "node", LONGEST_DELAY);
        self.disk.repair();
    }
}

#[derive(Debug, Default, PartialEq)]
struct Report {
    trace: Vec<String>,
    disk_jobs_cut_short: usize,
}

fn run(run: &Run<Crash>) -> Report {
    let seed = run.seed;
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

    let mut report = Report::default();
    for crash in &run.faults {
        let cut_short = node.run_until(*crash, &mut sim);
        report.disk_jobs_cut_short += usize::from(cut_short);
        let (time, promised) = (sim.elapsed(), node.promised_parts());
        report
            .trace
            .push(format!("{time:?} {crash:?} {cut_short} {promised:?}"));
        node.crash(crash.kind, crash.down, &mut sim);
    }
    while video.borrow().is_none() {
        sim.step().unwrap();
    }

    // Whatever is only in memory by now would be lost.
    node.crash(CrashKind::PowerCut, Duration::ZERO, &mut sim);
    let video = video.take().unwrap();
    report.trace.push(format!("{:?} {video:?}", sim.elapsed()));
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
