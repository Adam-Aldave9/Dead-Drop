//! Breaks the chunk store at every disk call, then cuts the power.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    cell::{Cell, RefCell},
    path::{Path, PathBuf},
    rc::Rc,
    thread,
};

use bytes::Bytes;
use video_env::{
    Env,
    sim::{Fault, SimDisk},
};
use video_storage::{ChunkStore, DataDir, Decision, Deletion, OpenError};
use video_types::{ChunkId, NodeChunks, StoreError};

const ROOT: &str = "/data";
const BLOCK: u64 = 512;
const NO_LIMIT: u64 = u64::MAX;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Before {
    /// The fault can hit the first start as well as the write.
    NewFolder,
    Stored,
    Damaged,
    Deleted,
    /// The node was killed between the rename and the sync of the folder. The fault
    /// then hits the next start.
    Renamed,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum After {
    PowerCut,
    SendAgain,
    Confirm,
}

#[derive(Debug, Clone, Copy)]
struct Case {
    before: Before,
    /// How many disk calls succeed before the fault.
    calls: u64,
    fault: Fault,
    after: After,
}

#[derive(Debug, Clone, Copy)]
struct Outcome {
    fault_reached: bool,
    /// The chunk was acknowledged or confirmed, and nothing has damaged or deleted it since.
    promised: bool,
}

fn chunk() -> (ChunkId, Bytes) {
    let data: Bytes = (0..2_100_u32).map(|n| (n % 251) as u8 + 1).collect();
    (ChunkId::of(&data), data)
}

fn chunk_path(id: ChunkId) -> PathBuf {
    let name = id.to_string();
    Path::new(ROOT).join("chunks").join(&name[..2]).join(name)
}

async fn open(env: &Env, capacity: u64) -> Result<ChunkStore, OpenError> {
    let data_dir = DataDir::open(env.clone(), ROOT.into()).await?;
    ChunkStore::open(data_dir, capacity, Deletion::Delete).await
}

fn flip_a_bit(env: &Env, id: ChunkId) {
    let file = env.disk.open_or_create(&chunk_path(id)).unwrap();
    let mut byte = [0];
    file.read_at(1_000, &mut byte).unwrap();
    file.write_at(1_000, &[byte[0] ^ 1]).unwrap();
    file.sync().unwrap();
}

fn read_file(env: &Env, path: &Path) -> Option<Vec<u8>> {
    let file = env.disk.open(path).ok()?;
    let mut data = vec![0; file.size().unwrap() as usize];
    file.read_at(0, &mut data).unwrap();
    Some(data)
}

async fn prepare(env: &Env, disk: &SimDisk, before: Before) {
    let (id, data) = chunk();
    let store = open(env, NO_LIMIT).await.unwrap();
    match before {
        Before::NewFolder => {}
        Before::Stored => store.put(id, data).await.unwrap(),
        Before::Damaged => {
            store.put(id, data).await.unwrap();
            flip_a_bit(env, id);
        }
        Before::Deleted => {
            store.put(id, data).await.unwrap();
            store.delete_if(id, |_| Decision::Delete).await.unwrap();
        }
        Before::Renamed => {
            let create_write_sync_rename = 4;
            disk.break_after(create_write_sync_rename, Fault::Stop);
            store.put(id, data).await.unwrap_err();
            assert!(disk.repair());
            assert!(read_file(env, &chunk_path(id)).is_some());
        }
    }
}

async fn run_until_the_power_cut(env: &Env, disk: &SimDisk, case: Case) -> Outcome {
    let (id, data) = chunk();
    let mut promised = case.before == Before::Stored;
    if case.before != Before::NewFolder {
        prepare(env, disk, case.before).await;
    }

    let mut running = None;
    if matches!(case.before, Before::NewFolder | Before::Renamed) {
        disk.break_after(case.calls, case.fault);
        running = open(env, NO_LIMIT).await.ok();
    } else {
        running.replace(open(env, NO_LIMIT).await.unwrap());
        disk.break_after(case.calls, case.fault);
    }
    if let Some(store) = &running
        && case.before != Before::Renamed
    {
        promised |= store.put(id, data.clone()).await.is_ok();
    }
    if case.fault == Fault::Stop {
        running = None;
    }
    let fault_reached = disk.repair();

    if case.after != After::PowerCut {
        let store = match running {
            Some(store) => store,
            None => open(env, NO_LIMIT).await.unwrap(),
        };
        if case.after == After::SendAgain {
            store.put(id, data.clone()).await.unwrap();
            promised = true;
        }
        let confirmed = store.confirm(vec![id]).await.unwrap() == [Some(data.len() as u32)];
        assert!(confirmed || !promised, "forgotten: {case:?}");
        // A start does not read the chunks, so it cannot know that one is damaged.
        promised |= confirmed && case.before != Before::Damaged;
        if promised {
            assert!(store.get(id).await.unwrap() == data, "{case:?}");
        }
    }
    Outcome {
        fault_reached,
        promised,
    }
}

async fn check_after_the_power_cut(env: &Env, case: Case, promised: bool) {
    let (id, data) = chunk();
    let left = read_file(env, &chunk_path(id));
    if promised {
        assert!(left.is_some_and(|left| left == data), "lost: {case:?}");
        let format = read_file(env, &Path::new(ROOT).join("format.json"));
        assert!(format.is_some(), "no layout version: {case:?}");
    } else if let Some(left) = left
        && case.before != Before::Damaged
    {
        assert!(left == data, "torn: {case:?}");
    }

    let store = open(env, NO_LIMIT).await.unwrap();
    match store.get(id).await {
        Ok(read) => assert!(read == data, "{case:?}"),
        Err(StoreError::NotFound(_)) => assert!(!promised, "not found: {case:?}"),
        Err(error) => panic!("{error:?} in {case:?}"),
    }
    store.put(id, data.clone()).await.unwrap();
    assert!(store.get(id).await.unwrap() == data, "{case:?}");
}

/// Returns whether the case reached its fault.
fn run(case: Case) -> bool {
    let mut builder = video_sim::builder(case.calls);
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();

    let disk = SimDisk::new();
    let env = Env::simulated(case.calls, disk.clone());
    let outcome = Rc::new(Cell::new(None));
    let finished = Rc::new(Cell::new(false));
    let (saved, done) = (Rc::clone(&outcome), Rc::clone(&finished));
    sim.host("node", move || {
        let (env, disk) = (env.clone(), disk.clone());
        let (saved, done) = (Rc::clone(&saved), Rc::clone(&done));
        async move {
            match saved.get() {
                None => {
                    env.disk.create_dir(Path::new(ROOT))?;
                    env.disk.sync_dir(Path::new("/"))?;
                    saved.set(Some(run_until_the_power_cut(&env, &disk, case).await));
                }
                Some(Outcome { promised, .. }) => {
                    check_after_the_power_cut(&env, case, promised).await;
                    done.set(true);
                }
            }
            Ok(())
        }
    });
    sim.step().unwrap();
    sim.crash("node");
    sim.bounce("node");
    sim.step().unwrap();
    assert!(finished.get(), "{case:?}");
    outcome.get().unwrap().fault_reached
}

/// Returns how many cases reached their fault.
fn break_every_call(before: Before) -> usize {
    let run_all = |fault, after, first, step| {
        (first..)
            .step_by(step)
            .map(|calls| Case {
                before,
                calls,
                fault,
                after,
            })
            .take_while(|case| run(*case))
            .count()
    };
    let workers = thread::available_parallelism().map_or(1, usize::from);
    thread::scope(|scope| {
        let threads: Vec<_> = (0..workers)
            .map(|worker| {
                scope.spawn(move || {
                    let mut reached = 0;
                    for fault in [Fault::FailOnce, Fault::Stop] {
                        for after in [After::PowerCut, After::SendAgain, After::Confirm] {
                            reached += run_all(fault, after, worker as u64, workers);
                        }
                    }
                    reached
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .sum()
    })
}

#[test]
fn a_fault_in_the_first_start_or_write_loses_nothing_that_was_promised() {
    assert!(break_every_call(Before::NewFolder) > 6 * 3 * 256);
}

#[test]
fn a_fault_in_the_start_after_a_kill_loses_nothing_that_was_promised() {
    assert!(break_every_call(Before::Renamed) > 6 * 3 * 256);
}

#[test]
fn a_fault_while_a_chunk_is_sent_again_loses_nothing_that_was_promised() {
    for before in [Before::Stored, Before::Damaged, Before::Deleted] {
        assert!(break_every_call(before) >= 6 * 3, "{before:?}");
    }
}

#[test]
fn sending_a_chunk_again_replaces_a_copy_that_cannot_be_read() {
    let mut sim = video_sim::builder(1).build();
    let disk = SimDisk::new();
    let env = Env::simulated(1, disk.clone());
    sim.client("node", async move {
        env.disk.create_dir(Path::new(ROOT))?;
        let (id, data) = chunk();
        let store = open(&env, data.len() as u64).await?;
        store.put(id, data.clone()).await?;

        let open_size_read = 3;
        for calls in 0..open_size_read {
            disk.break_after(calls, Fault::FailOnce);
            store.put(id, data.clone()).await?;
            assert!(disk.repair());
            disk.break_after(calls, Fault::FailOnce);
            assert!(matches!(store.get(id).await, Err(StoreError::Failed(_))));
            assert_eq!(store.get(id).await?, data);
        }
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn a_write_to_a_full_disk_fails_and_leaves_nothing_behind() {
    let mut sim = video_sim::builder(1).build();
    let env = Env::simulated(1, SimDisk::with_capacity(3_000));
    let checked = Rc::new(RefCell::new(Vec::new()));
    let output = Rc::clone(&checked);
    sim.client("node", async move {
        env.disk.create_dir(Path::new(ROOT))?;
        let store = open(&env, NO_LIMIT).await?;
        let (first, first_data) = chunk();
        store.put(first, first_data.clone()).await?;

        let tmp = Path::new(ROOT).join("tmp");
        let unfinished = env.disk.read_dir(&tmp)?;
        let second_data = first_data.slice(1..);
        let second = ChunkId::of(&second_data);
        let refused = store.put(second, second_data.clone()).await;
        assert!(matches!(refused, Err(StoreError::Full)));
        assert_eq!(store.confirm(vec![second]).await?, [None]);
        assert_eq!(read_file(&env, &chunk_path(second)), None);
        assert_eq!(env.disk.read_dir(&tmp)?, unfinished);

        assert_eq!(store.get(first).await?, first_data);
        store.delete_if(first, |_| Decision::Delete).await?;
        store.put(second, second_data).await?;
        output.borrow_mut().push(second);
        Ok(())
    });
    sim.run().unwrap();
    assert_eq!(checked.borrow().len(), 1);
}
