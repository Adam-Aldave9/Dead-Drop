//! Breaks the metadata log at every disk call and damages its file, then starts it again.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    cell::{Cell, RefCell},
    path::Path,
    rc::Rc,
    thread,
    time::Duration,
};

use reel_env::{
    Env,
    sim::{Fault, SimDisk},
};
use reel_meta::{LocalMetadata, LogError};
use reel_types::{Change, ChunkId, Metadata, Object, Outcome, RequestId, UploadId};

const ROOT: &str = "/data";
const BLOCK: u64 = 512;
const FAULTS: [Fault; 2] = [Fault::Stop, Fault::FailOnce];

#[derive(Debug, Clone, Copy)]
enum End {
    /// The disk keeps what was not synced.
    Kill,
    PowerCut,
}

/// One start of the node, until its disk breaks or it shuts down.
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
    acknowledged: RefCell<Vec<Outcome>>,
    fault_reached: Cell<bool>,
}

impl Node {
    fn new(seed: u64, disk: SimDisk) -> Self {
        Self {
            env: Env::simulated(seed, disk.clone()),
            disk,
            acknowledged: RefCell::default(),
            fault_reached: Cell::default(),
        }
    }

    async fn open(&self) -> Result<LocalMetadata, LogError> {
        LocalMetadata::open(self.env.clone(), ROOT.into()).await
    }

    fn create_root(&self) {
        self.env.disk.create_dir(Path::new(ROOT)).unwrap();
        self.env.disk.sync_dir(Path::new("/")).unwrap();
    }

    async fn live(&self, life: Life) {
        self.disk.break_after(life.calls, life.fault);
        if let Ok(metadata) = self.open().await {
            self.check(&metadata).await;
            self.use_metadata(&metadata).await;
        }
        self.fault_reached.set(self.disk.repair());
    }

    async fn check_after_the_last_life(&self) {
        let metadata = self.open().await.unwrap();
        self.check(&metadata).await;
        self.use_metadata(&metadata).await;
        assert_eq!(self.acknowledged.borrow().len(), 3);
        assert_eq!(metadata.videos().await.unwrap().len(), 1);
    }

    /// Opens an upload, commits it and opens another, as a client that repeats all of its
    /// requests after every restart.
    async fn use_metadata(&self, metadata: &LocalMetadata) {
        for number in 0..3 {
            let first = self.acknowledged.borrow().first().cloned();
            let change = match first {
                Some(Outcome::UploadOpened(upload)) if number == 1 => commit(upload.id, 100),
                _ => Change::OpenUpload,
            };
            let Ok(outcome) = metadata.propose(request(number), change).await else {
                let later = metadata.propose(request(9), Change::OpenUpload).await;
                assert!(later.is_err());
                metadata.failed().await;
                return;
            };
            let mut acknowledged = self.acknowledged.borrow_mut();
            match acknowledged.get(number) {
                Some(first_answer) => assert_eq!(&outcome, first_answer),
                None => acknowledged.push(outcome),
            }
        }
    }

    async fn check(&self, metadata: &LocalMetadata) {
        let acknowledged = self.acknowledged.borrow().clone();
        for outcome in acknowledged {
            let found = match &outcome {
                Outcome::UploadOpened(upload) => {
                    metadata.upload(upload.id).await.unwrap().as_ref() == Some(upload)
                }
                Outcome::VideoCommitted(id) => metadata.video(*id).await.unwrap().is_some(),
                Outcome::NoSuchUpload
                | Outcome::VideoDeleted(_)
                | Outcome::NoSuchVideo
                | Outcome::ClusterMapUpdated(_)
                | Outcome::WrongEpoch(_) => false,
            };
            assert!(found, "lost: {outcome:?}");
        }
    }
}

fn request(number: usize) -> RequestId {
    RequestId::from_bytes([number as u8; 16])
}

fn commit(upload_id: UploadId, chunks: usize) -> Change {
    let chunk = ChunkId::of(b"chunk");
    Change::CommitVideo {
        upload_id,
        title: "Talk".into(),
        media_type: "video/mp4".into(),
        object: Object::new(chunks as u64, 1, vec![chunk; chunks]).unwrap(),
    }
}

/// Goes through every life and then checks what is left. Returns whether the last life
/// reached its fault.
fn survives(lives: &[Life]) -> bool {
    let seed = lives.iter().fold(0, |seed, life| seed * 1_000 + life.calls);
    let mut builder = reel_sim::builder(seed);
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();

    let node = Rc::new(Node::new(seed, SimDisk::new()));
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
                    node.check_after_the_last_life().await;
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

fn on_a_host<F: Future<Output = ()> + 'static>(
    builder: turmoil::Builder,
    disk: SimDisk,
    test: impl FnOnce(Node) -> F + 'static,
) {
    let mut sim = builder.build();
    sim.client("node", async move {
        let node = Node::new(1, disk);
        node.create_root();
        test(node).await;
        Ok(())
    });
    sim.run().unwrap();
}

/// Moves the fault one step later at a time, until the last life ends without reaching it.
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
fn acknowledged_entries_survive_a_fault_at_any_disk_call() {
    for fault in FAULTS {
        for end in [End::Kill, End::PowerCut] {
            let calls = calls_until_no_fault(0, 1, |calls| vec![Life { calls, fault, end }]);
            assert!(calls > 0);
        }
    }
}

/// The power cut can also take what the first start wrote and never synced.
#[test]
fn acknowledged_entries_survive_a_power_cut_soon_after_a_kill() {
    const STEP: usize = 7;
    const WORKERS: usize = 4;
    let calls = calls_until_no_fault(0, 1, |calls| vec![killed(calls)]);
    thread::scope(|scope| {
        for worker in 0..WORKERS {
            scope.spawn(move || {
                for first in (worker..=calls).step_by(WORKERS) {
                    for fault in FAULTS {
                        calls_until_no_fault((first % STEP) as u64, STEP, |calls| {
                            let end = End::PowerCut;
                            vec![killed(first as u64), Life { calls, fault, end }]
                        });
                    }
                }
            });
        }
    });
}

#[test]
fn a_full_disk_stops_the_log_but_loses_nothing() {
    let disk = SimDisk::with_capacity(4 * 1024 * 1024);
    on_a_host(reel_sim::builder(1), disk, |node| async move {
        let metadata = node.open().await.unwrap();
        let mut change = Change::OpenUpload;
        for number in 0.. {
            let Ok(outcome) = metadata.propose(request(number), change).await else {
                break;
            };
            change = match &outcome {
                Outcome::UploadOpened(upload) => commit(upload.id, 5_000),
                Outcome::VideoCommitted(_)
                | Outcome::NoSuchUpload
                | Outcome::VideoDeleted(_)
                | Outcome::NoSuchVideo
                | Outcome::ClusterMapUpdated(_)
                | Outcome::WrongEpoch(_) => Change::OpenUpload,
            };
            node.acknowledged.borrow_mut().push(outcome);
        }
        metadata.failed().await;
        drop(metadata);

        assert!(node.acknowledged.borrow().len() > 2);
        node.check(&node.open().await.unwrap()).await;
    });
}

#[test]
fn a_damaged_file_never_passes_for_a_shorter_log() {
    const HEADER: usize = 320;
    /// redb keeps the number of the newest commit slot in this bit, which no checksum covers.
    const NEWEST_SLOT: (usize, u8) = (9, 0);

    on_a_host(reel_sim::builder(1), SimDisk::new(), |node| async move {
        let metadata = node.open().await.unwrap();
        node.use_metadata(&metadata).await;
        node.disk.break_after(0, Fault::Stop);
        drop(metadata);
        node.disk.repair();

        let log = Path::new("/data/meta.redb");
        let file = node.env.disk.open_or_create(log).unwrap();
        let mut good = vec![0; file.size().unwrap() as usize];
        file.read_at(0, &mut good).unwrap();

        let header = (0..HEADER).flat_map(|at| (0..8).map(move |bit| (at, bit)));
        let used = (HEADER..good.len()).filter(|&at| good[at] != 0);
        let sample = used.step_by(17).map(|at| (at, (at % 8) as u8));
        let mut refused = 0;
        for (at, bit) in header.chain(sample).filter(|flip| *flip != NEWEST_SLOT) {
            file.set_len(0).unwrap();
            file.write_at(0, &good).unwrap();
            file.write_at(at as u64, &[good[at] ^ (1 << bit)]).unwrap();
            match node.open().await {
                Ok(metadata) => node.check(&metadata).await,
                Err(_) => refused += 1,
            }
        }
        assert!(refused > 0);
    });
}

#[test]
fn an_upload_expires_after_12_hours() {
    const HOUR: Duration = Duration::from_secs(60 * 60);
    let mut builder = reel_sim::builder(1);
    builder
        .tick_duration(HOUR / 60)
        .simulation_duration(HOUR * 24);
    on_a_host(builder, SimDisk::new(), |node| async move {
        let metadata = node.open().await.unwrap();
        let opened = metadata
            .propose(request(0), Change::OpenUpload)
            .await
            .unwrap();
        let Outcome::UploadOpened(upload) = opened else {
            panic!("{opened:?}");
        };
        assert_eq!(
            upload.deadline,
            node.env.clock.now().saturating_add(HOUR * 12)
        );

        node.env.clock.sleep(HOUR * 11).await;
        assert_eq!(
            metadata.upload(upload.id).await.unwrap(),
            Some(upload.clone())
        );
        node.env.clock.sleep(HOUR).await;
        assert_eq!(metadata.upload(upload.id).await.unwrap(), None);
        let late = metadata
            .propose(request(1), commit(upload.id, 1))
            .await
            .unwrap();
        assert_eq!(late, Outcome::NoSuchUpload);
    });
}
