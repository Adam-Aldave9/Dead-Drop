//! How long no upload has used a chunk, over stops, crashes and power cuts.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::pending,
    path::Path,
    rc::Rc,
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use proptest::{collection::vec, prelude::*};
use tokio::time::Instant;
use video_env::{
    Clock, Env,
    sim::{Fault, SimDisk},
};
use video_sim::runs::on_every_core;
use video_storage::{ChunkStore, DataDir, Decision, Deletion, OpenError};
use video_types::{ChunkId, NodeChunks, StoreError, Timestamp};

const ROOT: &str = "/data";
const HOUR: Duration = Duration::from_secs(60 * 60);
/// The age of a chunk that repair has just fetched, in hours.
const UNUSED: u64 = 24;

/// Only measures durations, because ages must not depend on the time of day.
struct Stopwatch(Arc<dyn Clock>);

impl Clock for Stopwatch {
    fn now(&self) -> Timestamp {
        panic!("the chunk store asked for the time of day");
    }

    fn instant(&self) -> Instant {
        self.0.instant()
    }
}

/// Lets a test cut its own power. It then starts again from the beginning.
#[derive(Clone, Default)]
struct Power {
    cut: Rc<Cell<bool>>,
}

impl Power {
    async fn cut(&self) -> bool {
        self.cut.set(true);
        pending().await
    }
}

/// Runs a node until `life` returns true. It starts again whenever that returns false or cuts the
/// power.
fn run_node<L>(seed: u64, life: impl Fn(Env, SimDisk, Power) -> L + 'static)
where
    L: Future<Output = bool> + 'static,
{
    let mut builder = video_sim::builder(seed);
    let mut sim = builder
        .tick_duration(HOUR)
        .simulation_duration(Duration::MAX)
        .build();
    let disk = SimDisk::new();
    let mut env = Env::simulated(seed, disk.clone());
    env.clock = Arc::new(Stopwatch(env.clock));
    let power = Power::default();
    let finished = Rc::new(Cell::new(false));
    let life = Rc::new(life);
    let (switch, done) = (power.clone(), Rc::clone(&finished));
    sim.host("node", move || {
        let (env, disk, power) = (env.clone(), disk.clone(), switch.clone());
        let (life, done) = (Rc::clone(&life), Rc::clone(&done));
        async move {
            let _ = env.disk.create_dir(Path::new(ROOT));
            env.disk.sync_dir(Path::new("/"))?;
            while !life(env.clone(), disk.clone(), power.clone()).await {}
            done.set(true);
            Ok(())
        }
    });
    while !finished.get() {
        sim.step().unwrap();
        if power.cut.take() {
            sim.crash("node");
            sim.bounce("node");
        }
    }
}

async fn open(env: &Env) -> Result<ChunkStore, OpenError> {
    let data_dir = DataDir::open(env.clone(), ROOT.into()).await?;
    ChunkStore::open(data_dir, u64::MAX, Deletion::Delete).await
}

fn chunk(number: u8) -> (ChunkId, Bytes) {
    let data = Bytes::from(vec![number; 10]);
    (ChunkId::of(&data), data)
}

fn id(number: u8) -> ChunkId {
    chunk(number).0
}

fn hours(time: Duration) -> u64 {
    (time.as_secs_f64() / HOUR.as_secs_f64()).round() as u64
}

/// The hours for which no upload has used the chunk.
fn age(store: &ChunkStore, number: u8) -> Option<u64> {
    store.unused_for(id(number)).map(hours)
}

fn damage(env: &Env, id: ChunkId) {
    let name = id.to_string();
    let path = Path::new(ROOT).join("chunks").join(&name[..2]).join(name);
    let file = env.disk.open_or_create(&path).unwrap();
    file.write_at(0, b"damaged").unwrap();
    file.sync().unwrap();
}

const CHUNKS: u8 = 4;

#[derive(Debug, Clone)]
enum Step {
    Put(u8),
    /// Repair stores a copy from another node.
    Fetch(u8),
    Confirm(Vec<u8>),
    Have(Vec<u8>),
    Get(u8),
    /// The disk damages the copy, and nobody knows it yet.
    Damage(u8),
    Delete(u8),
    /// Deletes the chunk only if no upload has used it for so long that repair could have made it.
    DeleteUnused(u8),
    Wait(u64),
    /// The node stops cleanly and is off for some hours.
    Stop {
        off: u64,
        power_cut: bool,
    },
    Crash {
        power_cut: bool,
    },
}

fn steps() -> impl Strategy<Value = Vec<Step>> {
    let chunk = || 0..CHUNKS;
    let chunks = || vec(chunk(), 0..6);
    let step = prop_oneof![
        4 => chunk().prop_map(Step::Put),
        3 => chunk().prop_map(Step::Fetch),
        3 => chunks().prop_map(Step::Confirm),
        3 => chunks().prop_map(Step::Have),
        4 => chunk().prop_map(Step::Get),
        3 => chunk().prop_map(Step::Damage),
        2 => chunk().prop_map(Step::Delete),
        4 => chunk().prop_map(Step::DeleteUnused),
        6 => (1..30_u64).prop_map(Step::Wait),
        2 => (0..30_u64, any::<bool>()).prop_map(|(off, power_cut)| Step::Stop { off, power_cut }),
        1 => any::<bool>().prop_map(|power_cut| Step::Crash { power_cut }),
    ];
    vec(step, 1..40)
}

enum Next {
    Start { power_cut: bool },
    Finish,
}

#[derive(Default)]
struct Expected {
    /// The age of each stored chunk, in hours.
    ages: BTreeMap<u8, u64>,
    /// Deleted since the last start, so a power cut can bring them back.
    deleted: BTreeSet<u8>,
    /// The files that are damaged, whether they are still there or can only come back.
    damaged: BTreeSet<u8>,
    /// The files in `bad/`, which stay for good.
    moved: BTreeSet<u8>,
    /// The ages of chunks that are gone because they were damaged.
    remembered: BTreeMap<u8, u64>,
}

impl Expected {
    fn use_chunk(&mut self, number: u8) -> bool {
        self.ages.get_mut(&number).map(|age| *age = 0).is_some()
    }

    /// A good copy takes the place of whatever was there.
    fn store(&mut self, number: u8, age: u64) {
        if self.ages.contains_key(&number) && self.damaged.contains(&number) {
            self.moved.insert(number);
        }
        self.ages.insert(number, age);
        self.damaged.remove(&number);
        self.deleted.remove(&number);
        self.remembered.remove(&number);
    }

    async fn start(&mut self, store: &ChunkStore) {
        for number in std::mem::take(&mut self.deleted) {
            if store.have(vec![id(number)]).await.unwrap() == [true] {
                self.ages.insert(number, 0);
            }
        }
        let gone = self.moved.iter().filter(|id| !self.ages.contains_key(id));
        self.remembered = gone.map(|number| (*number, 0)).collect();
    }

    fn check(&self, store: &ChunkStore) {
        for number in 0..CHUNKS {
            assert_eq!(age(store, number), self.ages.get(&number).copied());
        }
        assert_eq!(store.counters().chunks, self.ages.len() as u64);
    }
}

/// Takes the steps until the node has to start again, or until none are left.
async fn take_steps(env: &Env, steps: &mut VecDeque<Step>, expected: &mut Expected) -> Next {
    let store = open(env).await.unwrap();
    expected.start(&store).await;
    expected.check(&store);
    while let Some(step) = steps.pop_front() {
        match step {
            Step::Put(number) => {
                let (id, data) = chunk(number);
                store.put(id, data).await.unwrap();
                expected.store(number, 0);
            }
            Step::Fetch(number) => {
                let (id, data) = chunk(number);
                store
                    .put_fetched(id, data, HOUR * UNUSED as u32)
                    .await
                    .unwrap();
                let stored = expected.ages.get(&number);
                let age = stored.or_else(|| expected.remembered.get(&number));
                expected.store(number, age.copied().unwrap_or(UNUSED));
            }
            Step::Confirm(numbers) => {
                let ids = numbers.iter().copied().map(id).collect();
                let sizes = store.confirm(ids).await.unwrap();
                let known = numbers.iter().map(|number| expected.use_chunk(*number));
                let known: Vec<_> = known.map(|known| known.then_some(10)).collect();
                assert_eq!(sizes, known);
            }
            Step::Have(numbers) => {
                let ids = numbers.iter().copied().map(id).collect();
                let known = numbers
                    .iter()
                    .map(|number| expected.ages.contains_key(number));
                assert_eq!(store.have(ids).await.unwrap(), known.collect::<Vec<_>>());
            }
            Step::Get(number) => match store.get(id(number)).await {
                Ok(data) => {
                    assert_eq!(data, chunk(number).1);
                    assert!(expected.ages.contains_key(&number));
                    assert!(!expected.damaged.contains(&number));
                }
                Err(StoreError::NotFound(_)) => {
                    if let Some(age) = expected.ages.remove(&number) {
                        assert!(expected.damaged.remove(&number));
                        expected.moved.insert(number);
                        expected.remembered.insert(number, age);
                    }
                }
                Err(error) => panic!("{error:?}"),
            },
            Step::Damage(number) => {
                if expected.ages.contains_key(&number) {
                    damage(env, id(number));
                    expected.damaged.insert(number);
                }
            }
            Step::Delete(number) => {
                let deleted = store.delete_if(id(number), |_| Decision::Delete).await;
                assert!(deleted.unwrap());
                if expected.ages.remove(&number).is_some() {
                    expected.deleted.insert(number);
                }
                expected.remembered.remove(&number);
            }
            Step::DeleteUnused(number) => {
                let deleted = store.delete_if(id(number), |unused_for| {
                    if unused_for.map(hours) >= Some(UNUSED) {
                        Decision::Delete
                    } else {
                        Decision::Keep
                    }
                });
                let is_unused = expected.ages.get(&number) >= Some(&UNUSED);
                assert_eq!(deleted.await.unwrap(), is_unused);
                if is_unused {
                    expected.ages.remove(&number);
                    expected.deleted.insert(number);
                }
            }
            Step::Wait(hours) => {
                env.clock.sleep(HOUR * hours as u32).await;
                let ages = expected.ages.values_mut();
                for age in ages.chain(expected.remembered.values_mut()) {
                    *age += hours;
                }
            }
            Step::Stop { off, power_cut } => {
                store.close().await.unwrap();
                env.clock.sleep(HOUR * off as u32).await;
                return Next::Start { power_cut };
            }
            Step::Crash { power_cut } => {
                for age in expected.ages.values_mut() {
                    *age = 0;
                }
                return Next::Start { power_cut };
            }
        }
        expected.check(&store);
    }
    Next::Finish
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    #[test]
    fn ages_follow_every_sequence_of_calls(steps in steps(), seed in any::<u64>()) {
        let script = Rc::new(RefCell::new((VecDeque::from(steps), Expected::default())));
        run_node(seed, move |env, _, power| {
            let script = Rc::clone(&script);
            async move {
                let (mut steps, mut expected) = script.take();
                let next = take_steps(&env, &mut steps, &mut expected).await;
                script.replace((steps, expected));
                match next {
                    Next::Finish => true,
                    Next::Start { power_cut: false } => false,
                    Next::Start { power_cut: true } => power.cut().await,
                }
            }
        });
    }
}

/// An upload may still rely on the copy that was damaged.
#[test]
fn a_damaged_copy_that_repair_replaces_keeps_its_age() {
    run_node(1, async |env, _, _| {
        let store = open(&env).await.unwrap();
        let (id, data) = chunk(1);
        store.put(id, data.clone()).await.unwrap();
        env.clock.sleep(HOUR * 3).await;
        damage(&env, id);
        store
            .put_fetched(id, data.clone(), HOUR * UNUSED as u32)
            .await
            .unwrap();
        assert_eq!(age(&store, 1), Some(3));
        assert_eq!(store.get(id).await.unwrap(), data);
        true
    });
}

const OLD: u8 = 1;
const NEW: u8 = 2;
/// The ages of both when the node stops, in hours.
const SAVED: [Option<u64>; 2] = [Some(7), Some(2)];
const JUST_USED: [Option<u64>; 2] = [Some(0), Some(0)];

#[derive(Debug, Clone, Copy, PartialEq)]
enum Breaks {
    Nowhere,
    WhileStopping,
    WhileStarting,
}

/// A node stops, starts, takes an upload and dies, starts, takes another one and dies.
#[derive(Debug, Clone, Copy)]
struct Case {
    breaks: Breaks,
    /// How many disk calls succeed before the fault.
    calls: u64,
    fault: Fault,
    /// Whether the power is cut after each of the first three parts.
    power_cuts: [bool; 3],
}

#[derive(Default)]
struct Progress {
    part: Cell<usize>,
    fault_reached: Cell<bool>,
    /// The first start failed, so no upload has used the chunks since they were saved.
    start_failed: Cell<bool>,
}

fn ages(store: &ChunkStore) -> [Option<u64>; 2] {
    [OLD, NEW].map(|number| age(store, number))
}

/// An upload uses the old chunk, and the node dies without saving anything.
async fn upload_and_die(env: &Env, store: ChunkStore) {
    let sizes = store.confirm(vec![id(OLD)]).await.unwrap();
    assert_eq!(sizes, [Some(10)]);
    env.clock.sleep(HOUR).await;
}

async fn stop(env: &Env, disk: &SimDisk, case: Case) {
    let store = open(env).await.unwrap();
    for number in [OLD, NEW] {
        let (id, data) = chunk(number);
        store.put(id, data).await.unwrap();
    }
    env.clock.sleep(HOUR * 5).await;
    store.confirm(vec![id(NEW)]).await.unwrap();
    env.clock.sleep(HOUR * 2).await;
    if case.breaks == Breaks::WhileStopping {
        disk.break_after(case.calls, case.fault);
    }
    let closed = store.close().await;
    assert!(
        closed.is_ok() || disk.fault_reached(),
        "{closed:?} in {case:?}"
    );
    let refused = store.confirm(vec![id(OLD)]).await;
    assert!(
        matches!(refused, Err(StoreError::Unavailable(_))),
        "{case:?}"
    );
}

async fn live(env: Env, disk: SimDisk, power: Power, case: Case, progress: Rc<Progress>) -> bool {
    let part = progress.part.get();
    progress.part.set(part + 1);
    match part {
        0 => stop(&env, &disk, case).await,
        1 => {
            if case.breaks == Breaks::WhileStarting {
                disk.break_after(case.calls, case.fault);
            }
            let started = open(&env).await;
            if disk.repair() {
                progress.fault_reached.set(true);
            }
            match started {
                Ok(store) => {
                    let ages = ages(&store);
                    let may_be_lost = progress.fault_reached.get() && ages == JUST_USED;
                    assert!(ages == SAVED || may_be_lost, "{ages:?} in {case:?}");
                    upload_and_die(&env, store).await;
                }
                Err(error) => {
                    assert!(progress.fault_reached.get(), "{error:?} in {case:?}");
                    progress.start_failed.set(true);
                }
            }
        }
        2 => {
            let store = open(&env).await.unwrap();
            let ages = ages(&store);
            let may_be_saved = progress.start_failed.get() && ages == SAVED;
            assert!(ages == JUST_USED || may_be_saved, "{ages:?} in {case:?}");
            upload_and_die(&env, store).await;
        }
        _ => {
            let store = open(&env).await.unwrap();
            assert_eq!(ages(&store), JUST_USED, "{case:?}");
            return true;
        }
    }
    if disk.repair() {
        progress.fault_reached.set(true);
    }
    env.clock.sleep(HOUR * 3).await;
    case.power_cuts[part] && power.cut().await
}

/// Returns whether the case reached its fault.
fn run(case: Case) -> bool {
    let progress = Rc::new(Progress::default());
    let output = Rc::clone(&progress);
    run_node(case.calls, move |env, disk, power| {
        live(env, disk, power, case, Rc::clone(&progress))
    });
    output.fault_reached.get()
}

const POWER_CUTS: [[bool; 3]; 8] = [
    [false, false, false],
    [false, false, true],
    [false, true, false],
    [false, true, true],
    [true, false, false],
    [true, false, true],
    [true, true, false],
    [true, true, true],
];

/// The number of disk calls until the node has stopped or started. After a power cut a start has
/// fewer of them, because turmoil goes on listing files in `tmp/` that were renamed.
fn calls_until_done(breaks: Breaks, power_cuts: [bool; 3]) -> u64 {
    let reached = |calls: &u64| {
        run(Case {
            breaks,
            calls: *calls,
            fault: Fault::FailOnce,
            power_cuts,
        })
    };
    let mut last = 0;
    for step in [100, 10, 1] {
        let calls = (0..).map(|count| last + count * step);
        last = calls.take_while(reached).last().unwrap_or(last);
    }
    last + 1
}

/// Breaks the chosen disk calls, with every kind of fault and every combination of power cuts.
fn check_faults(breaks: Breaks, is_chosen: impl Fn(u64, u64) -> bool + Sync) {
    on_every_core(&POWER_CUTS, |&power_cuts| {
        let end = calls_until_done(breaks, power_cuts);
        for calls in (0..end).filter(|calls| is_chosen(*calls, end)) {
            for fault in [Fault::FailOnce, Fault::Stop] {
                let case = Case {
                    breaks,
                    calls,
                    fault,
                    power_cuts,
                };
                assert!(run(case), "{case:?}");
            }
        }
    });
}

#[test]
fn a_stop_and_a_start_keep_the_ages() {
    for power_cuts in POWER_CUTS {
        let case = Case {
            breaks: Breaks::Nowhere,
            calls: 0,
            fault: Fault::Stop,
            power_cuts,
        };
        assert!(!run(case));
    }
}

#[test]
fn a_fault_while_the_node_stops_never_makes_a_chunk_older() {
    let create_write_sync_rename_sync = 5;
    let end = calls_until_done(Breaks::WhileStopping, POWER_CUTS[0]);
    assert_eq!(end, create_write_sync_rename_sync);
    check_faults(Breaks::WhileStopping, |_, _| true);
}

/// The file is read and removed with the last calls of a start. Before that, a start mostly goes
/// through the folders, so only some of those calls break.
#[test]
fn a_fault_while_the_node_starts_never_makes_a_chunk_older() {
    check_faults(Breaks::WhileStarting, |calls, end| {
        calls < 10 || calls + 10 > end || calls.is_multiple_of(100)
    });
}
