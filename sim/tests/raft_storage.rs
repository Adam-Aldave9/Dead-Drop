//! Breaks Raft's storage at every disk call and damages its file, then starts it again.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    cell::{Cell, OnceCell, RefCell},
    collections::{BTreeMap, BTreeSet},
    io,
    ops::RangeInclusive,
    path::Path,
    rc::Rc,
    thread,
};

use bytes::Bytes;
use futures_util::stream;
use openraft::{
    EntryPayload, Membership, RaftLogReader, RaftSnapshotBuilder, StorageHelper, StoredMembership,
    storage::{RaftLogStorage, RaftLogStorageExt, RaftStateMachine},
    testing::log_id,
    type_config::alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, VoteOf},
};
use video_env::{
    Env,
    sim::{Fault, SimDisk},
};
use video_meta::{Member, RaftStorage, State, TypeConfig, apply};
use video_types::{
    ChunkId, Command, Entry, FileKind, InstanceId, LogPosition, NodeId, Object, RequestId,
    Timestamp, UploadId, VideoFormat, VideoId,
};

type LogEntry = EntryOf<TypeConfig>;
type LogId = LogIdOf<TypeConfig>;
type Snapshot = SnapshotOf<TypeConfig, Bytes>;
type SnapshotMeta = SnapshotMetaOf<TypeConfig>;
type Vote = VoteOf<TypeConfig>;

const ROOT: &str = "/data";
const FILE: &str = "/data/raft.redb";
const BLOCK: u64 = 512;
const FAULTS: [Fault; 2] = [Fault::Stop, Fault::FailOnce];
const WORKERS: usize = 4;
const LEADER: InstanceId = InstanceId::from_bytes([7; 16]);

/// The last entry in the snapshot that another node sends.
const RECEIVED: u64 = 20;

/// What openraft asks of the storage, in an order in which it could.
#[derive(Debug, Clone)]
enum Step {
    Vote(u64),
    Append(Vec<LogEntry>),
    Commit(u64),
    TruncateAfter(u64),
    BuildSnapshot,
    InstallSnapshot,
    Purge(u64),
}

fn steps() -> Vec<Step> {
    let never_committed = (5..=6).map(|index| entry_of_term(2, index));
    vec![
        Step::Vote(1),
        Step::Append(entries(0..=2)),
        Step::Commit(2),
        Step::Vote(2),
        Step::Append(entries(3..=4).into_iter().chain(never_committed).collect()),
        Step::Vote(3),
        Step::TruncateAfter(4),
        Step::Append(entries(5..=8)),
        Step::Commit(7),
        Step::BuildSnapshot,
        Step::Purge(4),
        Step::InstallSnapshot,
        Step::Purge(RECEIVED),
        Step::Append(entries(21..=23)),
        Step::Commit(23),
    ]
}

/// The log that the group agrees on.
fn entries(indexes: RangeInclusive<u64>) -> Vec<LogEntry> {
    indexes
        .map(|index| entry_of_term(term(index), index))
        .collect()
}

fn term(index: u64) -> u64 {
    match index {
        0..=2 => 1,
        3..=4 => 2,
        _ => 3,
    }
}

fn entry_of_term(term: u64, index: u64) -> LogEntry {
    let payload = match index % 3 {
        0 if index == 0 => EntryPayload::Membership(members()),
        0 => EntryPayload::Blank,
        1 => EntryPayload::Normal(open_upload(index)),
        _ => EntryPayload::Normal(commit_video(index)),
    };
    LogEntry {
        log_id: log_id::<TypeConfig>(term, LEADER, index),
        payload,
    }
}

fn members() -> Membership<InstanceId, Member> {
    let member = Member {
        node_id: NodeId::new(1),
        address: "node-1:7000".into(),
    };
    let voters = BTreeSet::from([LEADER]);
    Membership::new(vec![voters], BTreeMap::from([(LEADER, member)])).unwrap()
}

fn open_upload(index: u64) -> Entry {
    let command = Command::OpenUpload {
        upload_id: UploadId::from_bytes([index as u8; 16]),
        deadline: Timestamp::from_millis(u64::MAX),
    };
    request(index, command)
}

/// Large enough to fill more than one page.
fn commit_video(index: u64) -> Entry {
    const CHUNKS: usize = 100;
    let command = Command::CommitVideo {
        upload_id: UploadId::from_bytes([index as u8 - 1; 16]),
        video_id: VideoId::from_bytes([index as u8; 16]),
        title: format!("Talk {index}"),
        name: "talk.mp4".into(),
        media_type: "video/mp4".into(),
        kind: FileKind::Video(VideoFormat::Mp4),
        object: Object::new(CHUNKS as u64, 1, vec![ChunkId::of(b"chunk"); CHUNKS]).unwrap(),
        first_job: None,
        owner: None,
    };
    request(index, command)
}

fn request(index: u64, command: Command) -> Entry {
    Entry {
        request_id: RequestId::from_bytes([index as u8; 16]),
        proposed_at: Timestamp::from_millis(index),
        command,
    }
}

fn agreed(index: u64) -> LogId {
    log_id::<TypeConfig>(term(index), LEADER, index)
}

fn state_at(last: Option<LogId>) -> State {
    let mut state = State::default();
    let entries = last.map_or(vec![], |last| entries(0..=last.index()));
    for entry in entries {
        let position = LogPosition::new(entry.log_id.index());
        if let EntryPayload::Normal(entry) = entry.payload {
            apply(&mut state, position, entry);
        }
    }
    state
}

fn received_snapshot() -> Snapshot {
    let state = state_at(Some(agreed(RECEIVED)));
    Snapshot {
        meta: SnapshotMeta {
            last_log_id: Some(agreed(RECEIVED)),
            last_membership: StoredMembership::new(Some(agreed(0)), members()),
        },
        snapshot: serde_json::to_vec(&state).unwrap().into(),
    }
}

/// Everything that the storage has to remember.
#[derive(Debug, Clone, Default, PartialEq)]
struct Stored {
    vote: Option<Vote>,
    entries: Vec<LogEntry>,
    purged: Option<LogId>,
    committed: Option<LogId>,
    snapshot: Option<LogId>,
}

impl Stored {
    async fn read(storage: &mut RaftStorage) -> io::Result<Self> {
        let stored = Self {
            vote: storage.log.read_vote().await?,
            entries: storage.log.try_get_log_entries(..).await?,
            purged: storage.log.get_log_state().await?.last_purged_log_id,
            committed: storage.log.read_committed().await?,
            snapshot: match storage.state_machine.get_current_snapshot().await? {
                Some(snapshot) => snapshot.meta.last_log_id,
                None => None,
            },
        };
        let last = storage.log.get_log_state().await?.last_log_id;
        assert_eq!(last, stored.last());
        Ok(stored)
    }

    fn last(&self) -> Option<LogId> {
        self.entries
            .last()
            .map(|entry| entry.log_id)
            .or(self.purged)
    }

    fn applied(&self) -> Option<LogId> {
        self.committed.max(self.snapshot)
    }

    fn after(mut self, step: &Step) -> Self {
        match step {
            Step::Vote(term) => self.vote = Some(Vote::new(*term, LEADER)),
            Step::Append(entries) => self.entries.extend(entries.clone()),
            Step::Commit(index) => self.committed = Some(agreed(*index)),
            Step::TruncateAfter(last) => {
                self.entries.retain(|entry| entry.log_id.index() <= *last);
            }
            Step::BuildSnapshot => self.snapshot = self.applied(),
            Step::InstallSnapshot => self.snapshot = Some(agreed(RECEIVED)),
            Step::Purge(last) => {
                self.purged = Some(agreed(*last));
                self.entries.retain(|entry| entry.log_id.index() > *last);
            }
        }
        self
    }

    /// At start, openraft drops a log that ends before the snapshot.
    fn after_start(self) -> Self {
        match self.applied() {
            Some(applied) if self.last() < Some(applied) => {
                self.after(&Step::Purge(applied.index()))
            }
            _ => self,
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum End {
    /// The disk keeps what was not synced.
    Kill,
    PowerCut,
}

/// One start of the node, until its disk breaks or all steps are done.
#[derive(Debug, Clone, Copy)]
struct Life {
    /// How many disk calls succeed before the fault.
    calls: u64,
    fault: Fault,
    end: End,
}

struct Node {
    env: Env,
    disk: SimDisk,
    steps: Vec<Step>,
    done: Cell<usize>,
    stored: RefCell<Stored>,
    instance_id: OnceCell<InstanceId>,
    fault_reached: Cell<bool>,
}

impl Node {
    fn new(seed: u64) -> Self {
        let disk = SimDisk::new();
        Self {
            env: Env::simulated(seed, disk.clone()),
            disk,
            steps: steps(),
            done: Cell::default(),
            stored: RefCell::default(),
            instance_id: OnceCell::default(),
            fault_reached: Cell::default(),
        }
    }

    fn create_root(&self) {
        self.env.disk.create_dir(Path::new(ROOT)).unwrap();
        self.env.disk.sync_dir(Path::new("/")).unwrap();
    }

    async fn open(&self) -> io::Result<RaftStorage> {
        RaftStorage::open(self.env.clone(), ROOT.into())
            .await
            .map_err(io::Error::other)
    }

    async fn live(&self, life: Life) {
        self.disk.break_after(life.calls, life.fault);
        let ended = self.run().await.map(drop);
        let reached = self.disk.repair();
        assert!(ended.is_ok() || reached, "{ended:?}");
        self.fault_reached.set(reached);
    }

    /// Starts the node and takes the steps that are left. Like openraft, it gives up at the
    /// first error.
    async fn run(&self) -> io::Result<RaftStorage> {
        let mut storage = self.open().await?;
        let id = *self.instance_id.get_or_init(|| storage.instance_id);
        assert_eq!(storage.instance_id, id);

        self.recognize(Stored::read(&mut storage).await?);
        self.start(&mut storage).await?;
        while let Some(step) = self.steps.get(self.done.get()) {
            take(step, &mut storage).await?;
            self.advance();
        }
        self.check(&mut storage).await?;
        Ok(storage)
    }

    fn advance(&self) {
        let step = &self.steps[self.done.get()];
        self.stored
            .replace_with(|stored| stored.clone().after(step));
        self.done.set(self.done.get() + 1);
    }

    /// The step that a fault interrupted has happened completely or not at all.
    fn recognize(&self, found: Stored) {
        let before = self.stored.borrow().clone();
        if found == before {
            return;
        }
        if found == before.clone().after_start() {
            self.stored.replace(found);
            return;
        }
        let interrupted = self.steps.get(self.done.get());
        let after = interrupted.map(|step| before.clone().after(step));
        assert_eq!(
            Some(&found),
            after.as_ref(),
            "before {interrupted:?}: {before:?}"
        );
        self.advance();
    }

    async fn start(&self, storage: &mut RaftStorage) -> io::Result<()> {
        StorageHelper::new(&mut storage.log, &mut storage.state_machine)
            .with_id(storage.instance_id)
            .get_initial_state()
            .await
            .map_err(io::Error::other)?;
        self.stored
            .replace_with(|stored| stored.clone().after_start());
        self.check(storage).await
    }

    async fn check(&self, storage: &mut RaftStorage) -> io::Result<()> {
        let found = Stored::read(storage).await?;
        assert_eq!(found, *self.stored.borrow());
        let (applied, members) = storage.state_machine.applied_state().await?;
        assert_eq!(applied, found.applied());
        assert_eq!(*members.log_id(), applied.map(|_| agreed(0)));
        storage
            .state_machine
            .read(|state| assert_eq!(*state, state_at(applied)));
        Ok(())
    }
}

async fn take(step: &Step, storage: &mut RaftStorage) -> io::Result<()> {
    let RaftStorage {
        log, state_machine, ..
    } = storage;
    match step {
        Step::Vote(term) => log.save_vote(&Vote::new(*term, LEADER)).await,
        Step::Append(entries) => log
            .blocking_append(entries.clone())
            .await
            .map_err(io::Error::other),
        Step::Commit(index) => {
            log.save_committed(Some(agreed(*index))).await?;
            let (applied, _) = state_machine.applied_state().await?;
            let first = applied.map_or(0, |applied| applied.index() + 1);
            let entries = log.try_get_log_entries(first..=*index).await?;
            let entries = entries.into_iter().map(|entry| Ok((entry, None)));
            state_machine.apply(stream::iter(entries)).await
        }
        Step::TruncateAfter(last) => log.truncate_after(Some(agreed(*last))).await,
        Step::BuildSnapshot => {
            let mut builder = state_machine.get_snapshot_builder().await;
            builder.build_snapshot().await.map(drop)
        }
        Step::InstallSnapshot => {
            let Snapshot { meta, snapshot } = received_snapshot();
            state_machine.install_snapshot(&meta, snapshot).await
        }
        Step::Purge(last) => log.purge(agreed(*last)).await,
    }
}

/// Goes through every life and then finishes the steps. Returns whether the last life
/// reached its fault.
fn survives(lives: &[Life]) -> bool {
    let seed = lives.iter().fold(0, |seed, life| seed * 1_000 + life.calls);
    let mut builder = video_sim::builder(seed);
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();

    let node = Rc::new(Node::new(seed));
    let starts = Cell::new(0);
    let (host, script) = (Rc::clone(&node), lives.to_vec());
    let finished = Rc::new(Cell::new(false));
    let finish = Rc::clone(&finished);
    sim.host("node", move || {
        let start = starts.replace(starts.get() + 1);
        let (node, life, finish) = (Rc::clone(&host), script.get(start).copied(), finish.clone());
        async move {
            if start == 0 {
                node.create_root();
            }
            match life {
                Some(life) => node.live(life).await,
                None => {
                    node.run().await?;
                    finish.set(true);
                }
            }
            Ok(())
        }
    });
    for life in lives {
        sim.step().unwrap();
        match life.end {
            End::Kill => {}
            End::PowerCut => sim.crash("node"),
        }
        sim.bounce("node");
    }
    sim.step().unwrap();
    assert!(finished.get(), "{lives:?}");
    node.fault_reached.get()
}

fn on_a_host<F: Future<Output = ()> + 'static>(test: impl FnOnce(Node) -> F + 'static) {
    let mut sim = video_sim::builder(1).build();
    sim.client("node", async move {
        let node = Node::new(1);
        node.create_root();
        test(node).await;
        Ok(())
    });
    sim.run().unwrap();
}

/// Moves the fault later each time, until the last life ends without reaching it.
fn calls_until_no_fault(first: u64, step: usize, lives: impl Fn(u64) -> Vec<Life>) -> usize {
    (first..)
        .step_by(step)
        .take_while(|&calls| survives(&lives(calls)))
        .count()
}

fn killed(calls: u64) -> Life {
    Life {
        calls,
        fault: Fault::Stop,
        end: End::Kill,
    }
}

#[test]
fn nothing_is_forgotten_after_a_fault_at_any_disk_call() {
    thread::scope(|scope| {
        for fault in FAULTS {
            for end in [End::Kill, End::PowerCut] {
                scope.spawn(move || {
                    let life = |calls| vec![Life { calls, fault, end }];
                    assert!(calls_until_no_fault(0, 1, life) > 0);
                });
            }
        }
    });
}

/// The power cut can also take what the first start wrote and never synced.
#[test]
fn nothing_is_forgotten_after_a_power_cut_soon_after_a_kill() {
    const STEP: usize = 31;
    let calls = calls_until_no_fault(0, 1, |calls| vec![killed(calls)]);
    thread::scope(|scope| {
        for worker in 0..WORKERS {
            scope.spawn(move || {
                for first in (worker..=calls).step_by(WORKERS) {
                    let fault = FAULTS[first / WORKERS % FAULTS.len()];
                    calls_until_no_fault((first % STEP) as u64, STEP, |calls| {
                        let end = End::PowerCut;
                        vec![killed(first as u64), Life { calls, fault, end }]
                    });
                }
            });
        }
    });
}

#[test]
fn a_damaged_file_never_passes_for_an_older_one() {
    thread::scope(|scope| {
        for worker in 0..WORKERS {
            scope.spawn(move || on_a_host(move |node| damage_every_part(node, worker)));
        }
    });
}

async fn damage_every_part(node: Node, worker: usize) {
    const HEADER: usize = 320;
    /// redb keeps the number of the newest commit slot in this bit, which no checksum covers.
    const NEWEST_SLOT: (usize, u8) = (9, 0);

    // The file of a node that was killed, because redb repairs that when it opens it.
    let storage = node.run().await.unwrap();
    node.disk.break_after(0, Fault::Stop);
    drop(storage);
    node.disk.repair();

    let file = node.env.disk.open_or_create(Path::new(FILE)).unwrap();
    let mut good = vec![0; file.size().unwrap() as usize];
    file.read_at(0, &mut good).unwrap();

    let header = (0..HEADER).flat_map(|at| (0..8).map(move |bit| (at, bit)));
    let used = (HEADER..good.len()).filter(|&at| good[at] != 0);
    let sample = used.step_by(97).map(|at| (at, (at % 8) as u8));
    let flips = header.chain(sample).filter(|flip| *flip != NEWEST_SLOT);
    let mut refused = 0;
    for (at, bit) in flips.skip(worker).step_by(WORKERS) {
        file.set_len(0).unwrap();
        file.write_at(0, &good).unwrap();
        file.write_at(at as u64, &[good[at] ^ (1 << bit)]).unwrap();
        // A node that starts has checked that nothing is missing.
        refused += u32::from(node.run().await.is_err());
    }
    assert!(refused > 0);
}

#[test]
fn a_slow_snapshot_never_replaces_a_newer_one() {
    on_a_host(|node| async move {
        let mut storage = node.open().await.unwrap();
        for step in [Step::Append(entries(0..=8)), Step::Commit(8)] {
            take(&step, &mut storage).await.unwrap();
        }
        let mut slow = storage.state_machine.get_snapshot_builder().await;
        for step in [Step::InstallSnapshot, Step::Purge(RECEIVED)] {
            take(&step, &mut storage).await.unwrap();
        }
        let built = slow.build_snapshot().await.unwrap();
        assert_eq!(built.meta.last_log_id, Some(agreed(8)));
        drop((slow, storage));

        let mut storage = node.open().await.unwrap();
        let stored = Stored::read(&mut storage).await.unwrap();
        assert_eq!(stored.snapshot, Some(agreed(RECEIVED)));
        node.stored.replace(stored);
        node.start(&mut storage).await.unwrap();
    });
}

#[test]
fn a_node_that_lost_its_disk_is_a_stranger() {
    on_a_host(|node| async move {
        node.run().await.unwrap();
        node.env.disk.remove_file(Path::new(FILE)).unwrap();

        let mut storage = node.open().await.unwrap();
        assert_ne!(Some(&storage.instance_id), node.instance_id.get());
        assert_eq!(Stored::read(&mut storage).await.unwrap(), Stored::default());
    });
}
