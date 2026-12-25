//! One node finds damaged chunks by itself, while its disk fails and its power is cut.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    future::pending,
    io,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use reel_env::{
    DirEntry, Disk, Env, File, Lock,
    sim::{Fault, SimDisk},
};
use reel_sim::runs::on_every_core;
use reel_storage::{ChunkStore, DataDir, Deletion, DiskCheck};
use reel_types::{ChunkId, Chunks, NodeChunks, StoreError};
use tokio::time::Instant;

const ROOT: &str = "/data";
const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(60 * 60);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);
/// The age of a chunk that repair has just fetched.
const UNUSED: Duration = DAY;
/// The most damaged files that a node keeps.
const MOST_BAD_FILES: usize = 64;

/// Notes which chunks are opened, and when, and which folders are synced.
struct WatchedDisk {
    disk: SimDisk,
    clock: Arc<dyn reel_env::Clock>,
    opened: Mutex<Vec<(Instant, ChunkId)>>,
    synced: Mutex<Vec<PathBuf>>,
}

impl Disk for WatchedDisk {
    fn open(&self, path: &Path) -> io::Result<Box<dyn File>> {
        if let Some(id) = named_after(path) {
            let now = self.clock.instant();
            self.opened.lock().unwrap().push((now, id));
        }
        self.disk.open(path)
    }

    fn create_new(&self, path: &Path) -> io::Result<Box<dyn File>> {
        self.disk.create_new(path)
    }

    fn open_or_create(&self, path: &Path) -> io::Result<Box<dyn File>> {
        self.disk.open_or_create(path)
    }

    fn create_dir(&self, path: &Path) -> io::Result<()> {
        self.disk.create_dir(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.disk.read_dir(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.disk.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.disk.remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.disk.remove_dir_all(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.synced.lock().unwrap().push(path.to_owned());
        self.disk.sync_dir(path)
    }

    fn lock(&self, path: &Path) -> io::Result<Lock> {
        self.disk.lock(path)
    }
}

struct Node {
    env: Env,
    disk: SimDisk,
    watched: Arc<WatchedDisk>,
    /// The test cuts its own power, and starts again from the beginning.
    power_cut: Rc<Cell<bool>>,
}

impl Node {
    async fn open(&self) -> ChunkStore {
        let data_dir = DataDir::open(self.env.clone(), ROOT.into()).await.unwrap();
        ChunkStore::open(data_dir, u64::MAX, Deletion::Off)
            .await
            .unwrap()
    }

    fn check(&self, store: &ChunkStore, period: Duration) -> DiskCheck {
        DiskCheck {
            env: self.env.clone(),
            store: store.clone(),
            period,
        }
    }

    /// Runs the disk check for this long.
    async fn check_for(&self, store: &ChunkStore, period: Duration, time: Duration) {
        let check = self.check(store, period);
        let ended = self.env.timeout(time, check.keep_checking()).await;
        assert!(ended.is_err());
    }

    async fn until_the_disk_fails(&self) {
        while !self.disk.fault_reached() {
            self.env.clock.sleep(Duration::from_secs(1)).await;
        }
    }

    async fn cut_the_power(&self) -> bool {
        self.power_cut.set(true);
        pending().await
    }

    fn opened(&self) -> Vec<(Instant, ChunkId)> {
        std::mem::take(&mut *self.watched.opened.lock().unwrap())
    }

    fn read_file(&self, path: &Path) -> Option<Vec<u8>> {
        let file = self.disk.open(path).ok()?;
        let mut data = vec![0; file.size().unwrap() as usize];
        file.read_at(0, &mut data).unwrap();
        Some(data)
    }

    fn bad_files(&self) -> Vec<ChunkId> {
        let files = self.disk.read_dir(&Path::new(ROOT).join("bad")).unwrap();
        files
            .iter()
            .map(|file| named_after(&file.path).unwrap())
            .collect()
    }

    fn flip_a_bit(&self, id: ChunkId) {
        let file = self.disk.open_or_create(&chunk_path(id)).unwrap();
        let mut byte = [0];
        file.read_at(5, &mut byte).unwrap();
        file.write_at(5, &[byte[0] ^ 1]).unwrap();
        file.sync().unwrap();
    }
}

fn named_after(path: &Path) -> Option<ChunkId> {
    path.file_name()?.to_str()?.parse().ok()
}

fn chunk_path(id: ChunkId) -> PathBuf {
    let name = id.to_string();
    Path::new(ROOT).join("chunks").join(&name[..2]).join(name)
}

fn bad_path(id: ChunkId) -> PathBuf {
    Path::new(ROOT).join("bad").join(id.to_string())
}

fn chunk(number: u32, size: usize) -> (ChunkId, Bytes) {
    let number = number.to_le_bytes();
    let data: Bytes = number.into_iter().cycle().take(size).collect();
    (ChunkId::of(&data), data)
}

fn chunks(count: u32, size: usize) -> BTreeMap<ChunkId, Bytes> {
    (0..count).map(|number| chunk(number, size)).collect()
}

async fn put_all(store: &ChunkStore, chunks: &BTreeMap<ChunkId, Bytes>) {
    for (id, data) in chunks {
        store.put(*id, data.clone()).await.unwrap();
    }
}

async fn is_stored(store: &ChunkStore, id: ChunkId) -> bool {
    store.have(vec![id]).await.unwrap() == [true]
}

/// Runs a node until `life` returns true. It starts again whenever that returns false or cuts the
/// power.
fn run_node<L>(seed: u64, tick: Duration, life: impl Fn(Rc<Node>) -> L + 'static)
where
    L: Future<Output = bool> + 'static,
{
    let mut builder = reel_sim::builder(seed);
    let mut sim = builder
        .tick_duration(tick)
        .simulation_duration(Duration::MAX)
        .build();
    let disk = SimDisk::new();
    let mut env = Env::simulated(seed, disk.clone());
    let watched = Arc::new(WatchedDisk {
        disk: disk.clone(),
        clock: Arc::clone(&env.clock),
        opened: Mutex::default(),
        synced: Mutex::default(),
    });
    env.disk = Arc::clone(&watched) as Arc<_>;
    let power_cut = Rc::<Cell<bool>>::default();
    let node = Rc::new(Node {
        env,
        disk,
        watched,
        power_cut: Rc::clone(&power_cut),
    });
    let finished = Rc::<Cell<bool>>::default();
    let (life, done) = (Rc::new(life), Rc::clone(&finished));
    sim.host("node", move || {
        let (node, life, done) = (Rc::clone(&node), Rc::clone(&life), Rc::clone(&done));
        async move {
            let _ = node.disk.create_dir(Path::new(ROOT));
            node.disk.sync_dir(Path::new("/"))?;
            while !life(Rc::clone(&node)).await {}
            done.set(true);
            Ok(())
        }
    });
    while !finished.get() {
        sim.step().unwrap();
        if power_cut.take() {
            sim.crash("node");
            sim.bounce("node");
        }
    }
}

#[test]
fn every_chunk_is_read_once_a_week() {
    const COUNT: u32 = 2_000;
    run_node(1, MINUTE / 2, async |node| {
        let store = node.open().await;
        let stored = chunks(COUNT, 10);
        put_all(&store, &stored).await;
        node.opened();
        let ages = || {
            let ages = stored.keys().map(|id| store.unused_for(*id).unwrap());
            ages.min().unwrap()
        };
        for week in 1..=2 {
            node.check_for(&store, DiskCheck::WEEK, DiskCheck::WEEK + HOUR)
                .await;
            let opened = node.opened();
            let mut times = BTreeMap::<_, usize>::new();
            for (_, id) in &opened {
                *times.entry(*id).or_default() += 1;
            }
            assert!(times.keys().eq(stored.keys()), "week {week}");
            assert!(
                opened.len() < COUNT as usize * 102 / 100,
                "{}",
                opened.len()
            );
            // It reads all the time, and never much at once.
            let start = opened[0].0;
            let on_day = |day: u32| {
                let day = start + DAY * day..start + DAY * (day + 1);
                opened.iter().filter(|(at, _)| day.contains(at)).count()
            };
            for day in 0..7 {
                assert!((240..=290).contains(&on_day(day)), "{}", on_day(day));
            }
        }
        // Nobody has read the chunks, and no upload has used them.
        assert_eq!(store.counters().reads, 0);
        assert!(ages() >= DiskCheck::WEEK * 2);
        assert_eq!(node.bad_files(), []);
        true
    });
}

#[test]
fn a_node_with_few_chunks_soon_gets_to_a_new_one() {
    run_node(1, MINUTE, async |node| {
        let store = node.open().await;
        let check = node.check(&store, DiskCheck::WEEK);
        let test = async {
            // With no chunk at all, it has nothing to do.
            node.env.clock.sleep(DAY).await;
            assert_eq!(node.opened(), []);
            let stored = chunks(5, 10);
            put_all(&store, &stored).await;
            for id in stored.keys() {
                node.flip_a_bit(*id);
            }
            node.env.clock.sleep(HOUR * 7).await;
            assert_eq!(node.bad_files(), stored.keys().copied().collect::<Vec<_>>());
            assert_eq!(store.counters().chunks, 0);
        };
        tokio::select! {
            never = check.keep_checking() => never,
            () = test => true,
        }
    });
}

#[test]
fn a_node_that_restarts_every_day_checks_all_chunks_over_time() {
    const COUNT: u32 = 700;
    let day = Rc::new(Cell::new(0));
    let seen = Rc::new(RefCell::new(BTreeMap::<ChunkId, u32>::new()));
    run_node(1, MINUTE, move |node| {
        let (day, seen) = (Rc::clone(&day), Rc::clone(&seen));
        async move {
            let store = node.open().await;
            let stored = chunks(COUNT, 10);
            if day.get() == 0 {
                put_all(&store, &stored).await;
                day.set(1);
                // turmoil is slow while it still knows the temporary names of all chunks.
                return node.cut_the_power().await;
            }
            node.opened();
            node.check_for(&store, DiskCheck::WEEK, DAY).await;
            for (_, id) in node.opened() {
                *seen.borrow_mut().entry(id).or_default() += 1;
            }
            day.set(day.get() + 1);
            if day.get() <= 7 * 10 {
                return false;
            }
            assert!(seen.borrow().keys().eq(stored.keys()));
            true
        }
    });
}

#[test]
fn the_check_reads_at_most_20_megabytes_a_second() {
    const SIZE: usize = 1_000_000;
    const COUNT: u32 = 40;
    run_node(1, Duration::from_millis(1), async |node| {
        let store = node.open().await;
        put_all(&store, &chunks(COUNT, SIZE)).await;
        node.opened();
        let time = Duration::from_secs(10);
        node.check_for(&store, Duration::from_secs(1), time).await;
        let read = node.opened().len() * SIZE;
        let most = 20_000_000 * time.as_secs() as usize + SIZE;
        assert!((most * 9 / 10..=most).contains(&read), "{read}");
        true
    });
}

#[test]
fn a_node_keeps_a_limited_number_of_damaged_files() {
    const COUNT: usize = MOST_BAD_FILES + 6;
    let started = Rc::new(Cell::new(false));
    run_node(1, MINUTE, move |node| {
        let started = Rc::clone(&started);
        async move {
            let store = node.open().await;
            let stored = chunks(COUNT as u32, 10);
            if started.replace(true) {
                // Those that found no place count again until the next check.
                assert_eq!(store.counters().chunks as usize, COUNT - MOST_BAD_FILES);
                put_all(&store, &stored).await;
                for (id, data) in &stored {
                    assert_eq!(store.get(*id).await.unwrap(), data);
                }
                return true;
            }
            put_all(&store, &stored).await;
            for id in stored.keys() {
                node.flip_a_bit(*id);
            }
            node.check_for(&store, DiskCheck::WEEK, HOUR * (COUNT as u32 + 2))
                .await;
            assert_eq!(store.counters().chunks, 0);
            assert_eq!(node.bad_files().len(), MOST_BAD_FILES);
            false
        }
    });
}

/// turmoil saves a move as soon as one of the folders is synced, but a real disk may bring back the
/// old name, or lose the file if the old folder comes first.
#[test]
fn a_move_is_synced_in_the_new_folder_and_then_in_the_old_one() {
    run_node(1, MINUTE, async |node| {
        let store = node.open().await;
        let (id, data) = chunk(1, 100);
        store.put(id, data).await.unwrap();
        node.flip_a_bit(id);
        node.watched.synced.lock().unwrap().clear();
        store.get(id).await.unwrap_err();
        let folders = [bad_path(id), chunk_path(id)].map(|path| path.parent().unwrap().to_owned());
        assert_eq!(*node.watched.synced.lock().unwrap(), folders);
        true
    });
}

/// A disk that is busy once must not cost the only copy of a chunk.
#[test]
fn a_chunk_that_cannot_be_read_gets_a_second_try_and_keeps_its_file() {
    let part = Rc::new(Cell::new(0));
    run_node(1, Duration::from_secs(1), move |node| {
        let part = Rc::clone(&part);
        async move {
            let (id, data) = chunk(1, 100);
            let store = node.open().await;
            if part.replace(part.get() + 1) == 1 {
                // The last start gave up on the chunk, but the file was fine.
                assert_eq!(store.get(id).await.unwrap(), data);
                return true;
            }
            store.put(id, data.clone()).await.unwrap();
            node.env.clock.sleep(HOUR).await;
            let open_size_read = 3;
            for calls in 0..open_size_read {
                node.disk.break_after(calls, Fault::FailOnce);
                node.check_for(&store, MINUTE, MINUTE * 5).await;
                assert!(node.disk.repair());
                assert!(is_stored(&store, id).await);
                assert_eq!(store.get(id).await.unwrap(), data);
            }

            node.disk.break_after(0, Fault::Stop);
            let is_busy_for_a_while = async {
                node.until_the_disk_fails().await;
                node.env.clock.sleep(MINUTE / 2).await;
                assert!(node.disk.repair());
            };
            tokio::join!(
                node.check_for(&store, MINUTE, MINUTE * 5),
                is_busy_for_a_while
            );
            assert!(is_stored(&store, id).await);

            // Only the reads fail, so the disk could still move the file.
            node.disk.break_after(0, Fault::FailOnce);
            let fails_again = async {
                node.until_the_disk_fails().await;
                node.disk.break_after(0, Fault::FailOnce);
            };
            tokio::join!(node.check_for(&store, MINUTE, MINUTE * 5), fails_again);
            assert!(node.disk.repair());
            assert!(!is_stored(&store, id).await);
            assert_eq!(node.read_file(&chunk_path(id)).unwrap(), data);
            assert_eq!(node.bad_files(), []);

            // Repair writes over the file, and an upload may still rely on the chunk.
            store.put_fetched(id, data.clone(), DAY).await.unwrap();
            assert_eq!(store.get(id).await.unwrap(), data);
            assert!(store.unused_for(id).unwrap() < UNUSED);

            node.disk.break_after(0, Fault::Stop);
            node.check_for(&store, MINUTE, MINUTE * 5).await;
            assert!(node.disk.repair());
            assert!(!is_stored(&store, id).await);
            false
        }
    });
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Finder {
    Check,
    Read,
    /// Repair or an upload sends the chunk again.
    Write,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum After {
    Nothing,
    /// The node gets a good copy before it stops, if it still can.
    GoodCopy,
}

#[derive(Debug, Clone, Copy)]
struct Case {
    finder: Finder,
    /// How many disk calls succeed before the fault.
    calls: u64,
    fault: Fault,
    after: After,
    power_cut: bool,
}

const SIZE: usize = 1_300;

/// Two chunks whose files are in one folder.
fn neighbors() -> [(ChunkId, Bytes); 2] {
    let first = chunk(0, SIZE);
    let folder = |id: ChunkId| id.as_bytes()[0];
    let mut others = (1..).map(|number| chunk(number, SIZE));
    let second = others.find(|(id, _)| folder(*id) == folder(first.0));
    [first, second.unwrap()]
}

/// What the first life of the node leaves behind.
#[derive(Default)]
struct Left {
    has_run: Cell<bool>,
    fault_reached: Cell<bool>,
    /// The node knew of the damage, and no call of its disk had failed.
    moved: Cell<bool>,
    /// The node said that it has a good copy.
    promised: Cell<bool>,
    damaged: RefCell<Vec<u8>>,
}

async fn find_the_damage(node: &Node, case: Case, left: &Left) {
    let [(id, data), (neighbor, neighbor_data)] = neighbors();
    let store = node.open().await;
    store.put(id, data.clone()).await.unwrap();
    store.put(neighbor, neighbor_data).await.unwrap();
    node.flip_a_bit(id);
    left.damaged
        .replace(node.read_file(&chunk_path(id)).unwrap());

    node.disk.break_after(case.calls, case.fault);
    match case.finder {
        Finder::Check => node.check_for(&store, MINUTE, MINUTE * 10).await,
        Finder::Read => match store.get(id).await {
            Err(StoreError::NotFound(_) | StoreError::Failed(_)) => {}
            other => panic!("{other:?} in {case:?}"),
        },
        Finder::Write => {
            let stored = store.put_fetched(id, data.clone(), DAY).await;
            left.promised.set(stored.is_ok());
        }
    }
    let reached = node.disk.repair();
    left.fault_reached.set(reached);
    let is_known = !is_stored(&store, id).await || left.promised.get();
    assert!(
        reached || is_known,
        "nobody has noticed the damage: {case:?}"
    );
    left.moved.set(!reached && is_known);
    if case.fault == Fault::FailOnce && case.after == After::GoodCopy {
        store.put_fetched(id, data.clone(), DAY).await.unwrap();
        left.promised.set(true);
    }
}

async fn look_after_the_restart(node: &Node, case: Case, left: &Left) {
    let [(id, data), (neighbor, neighbor_data)] = neighbors();
    let damaged = left.damaged.take();
    let kept = node.read_file(&bad_path(id));
    let stored = node.read_file(&chunk_path(id));
    if left.promised.get() {
        assert!(stored.as_ref() == Some(&data.to_vec()), "lost: {case:?}");
    } else if left.moved.get() {
        assert_eq!(stored, None, "the damaged file is back: {case:?}");
    }
    if left.moved.get() {
        assert!(kept.as_ref() == Some(&damaged), "not kept: {case:?}");
    }
    if stored.as_ref() != Some(&data.to_vec()) {
        let is_there = [&kept, &stored].contains(&&Some(damaged));
        assert!(is_there, "the damaged file is gone: {case:?}");
    }

    let store = node.open().await;
    assert_eq!(is_stored(&store, id).await, stored.is_some(), "{case:?}");
    node.check_for(&store, MINUTE, MINUTE * 10).await;
    match store.get(id).await {
        Ok(read) => assert!(read == data, "{case:?}"),
        Err(StoreError::NotFound(_)) => assert!(!left.promised.get(), "{case:?}"),
        Err(error) => panic!("{error:?} in {case:?}"),
    }
    store.put_fetched(id, data.clone(), DAY).await.unwrap();
    // The upload that relies on the chunk may have used it just before the damage.
    assert!(store.unused_for(id).unwrap() < UNUSED, "{case:?}");
    node.check_for(&store, MINUTE, MINUTE * 10).await;
    assert!(store.get(id).await.unwrap() == data, "{case:?}");
    assert!(store.get(neighbor).await.unwrap() == neighbor_data);
}

/// Returns whether the case reached its fault.
fn run(case: Case) -> bool {
    let left = Rc::new(Left::default());
    let output = Rc::clone(&left);
    run_node(case.calls, Duration::from_secs(10), move |node| {
        let left = Rc::clone(&left);
        async move {
            if left.has_run.replace(true) {
                look_after_the_restart(&node, case, &left).await;
                return true;
            }
            find_the_damage(&node, case, &left).await;
            case.power_cut && node.cut_the_power().await
        }
    });
    output.fault_reached.get()
}

/// The disk fails or the node dies at every call from the first look at the damaged file until a
/// good copy is stored.
#[test]
fn a_fault_while_a_damaged_file_is_moved_loses_neither_it_nor_a_good_copy() {
    let mut runs = Vec::new();
    for finder in [Finder::Check, Finder::Read, Finder::Write] {
        for fault in [Fault::FailOnce, Fault::Stop] {
            for after in [After::Nothing, After::GoodCopy] {
                runs.extend([false, true].map(|power_cut| (finder, fault, after, power_cut)));
            }
        }
    }
    on_every_core(&runs, |&(finder, fault, after, power_cut)| {
        let case = |calls| Case {
            finder,
            calls,
            fault,
            after,
            power_cut,
        };
        let reached = (0..200).take_while(|calls| run(case(*calls))).count();
        let look_twice_and_move = 3 + 3 + 4;
        let write = 5;
        let expected = match (finder, fault) {
            // A second try and later rounds of the check add calls of their own.
            (Finder::Check, Fault::FailOnce | Fault::Stop) => {
                assert!(reached >= look_twice_and_move, "{reached}");
                return;
            }
            (Finder::Read, _) => look_twice_and_move,
            (Finder::Write, _) => 3 + 4 + write,
        };
        assert_eq!(reached, expected, "{:?}", case(0));
    });
}
