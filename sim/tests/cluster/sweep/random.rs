//! Clients upload the same few files again and again and delete their videos, while nodes fail at
//! random moments and hours go by.

use std::{
    cell::RefCell,
    env,
    sync::{
        Mutex,
        atomic::{AtomicU32, Ordering},
    },
};

use video_env::{Env, sim::SimDisk};
use video_sim::{
    dice::Dice,
    runs::{self, Run},
    trace,
};
use video_storage::{Deletion, Mistake};
use video_types::{Change, Outcome, RequestId, api::VideoInfo};

use super::*;
use crate::{
    clients::Clients,
    faults::{self, Event, Fault, LAST},
    gateway::PART,
    nodes::{Cluster, FIVE, Running, Sweeping},
    repair::{EVERY, SOON, all_homes_have_while_hot, chunks_of, homes_of, is_one_of_the_homes},
    run_log::{RunLog, Sent},
    uploads::{FOREVER, Putter, file, other_file},
};

pub const FILES: u64 = 8;
pub const CLIENTS: u64 = 3;
pub const BLOCK: u64 = 512;
pub const POLL: Duration = Duration::from_millis(20);
/// By then, a client that waits for a node has given up.
pub const PATIENCE: Duration = Duration::from_secs(150);
pub const MAIN_TEST: &str = "sweep::random::no_sweep_takes_a_chunk_that_a_video_needs";

/// Often a whole day goes by, because nothing is swept before that. In a third of the runs, one node
/// also loses its disk.
fn draw(seed: u64) -> Vec<Fault> {
    let dice = Dice::new(seed.rotate_left(24));
    let mut faults = if dice.percent(66) {
        faults::draw_for_five_with_lost_disks(seed)
    } else {
        faults::draw_for_five(seed)
    };
    if dice.percent(50) {
        let at = Duration::ZERO;
        let clocks = faults::disagreeing_clocks(&dice);
        faults.extend(clocks.map(|event| Fault { at, event }));
    }
    let mut at = dice.millis(2_000..5_000);
    while at < LAST {
        let event = Event::PassTime(faults::draw_hours(&dice));
        faults.push(Fault { at, event });
        at += dice.millis(500..4_000);
    }
    faults.sort_by_key(|fault| fault.at);
    faults::with_log(seed, faults)
}

/// The only file that is no video.
pub const NO_VIDEO: u64 = 3;

pub fn data_of(number: u64) -> Vec<u8> {
    let make = if number == NO_VIDEO { other_file } else { file };
    make(number, PART as usize * (number as usize % 3 + 1) - 300)
}

/// Of all files.
pub fn all_chunks() -> BTreeSet<ChunkId> {
    let chunks = (0..FILES).flat_map(|number| {
        let data = data_of(number);
        chunks_of(&data).collect::<Vec<_>>()
    });
    chunks.collect()
}

#[derive(Clone, Copy, Default)]
pub struct Planted {
    pub in_sweep: Option<Mistake>,
    pub in_list: Option<video_meta::Mistake>,
    pub in_gateway: Option<video_gateway::Mistake>,
}

impl Planted {
    pub fn from_env() -> Self {
        let Ok(name) = env::var("VIDEO_MISTAKE") else {
            return Self::default();
        };
        let in_gateway = (name == "wait_for_log").then_some(video_gateway::Mistake::WaitForLog);
        let name = serde_json::Value::from(name);
        let planted = Self {
            in_sweep: serde_json::from_value(name.clone()).ok(),
            in_list: serde_json::from_value(name.clone()).ok(),
            in_gateway,
        };
        let is_known =
            planted.in_sweep.is_some() || planted.in_list.is_some() || planted.in_gateway.is_some();
        assert!(is_known, "there is no mistake {name}");
        planted
    }
}

/// A video that no client has deleted, and the number of its file.
pub type Uploaded = Rc<RefCell<Vec<(VideoInfo, u64)>>>;

pub struct Client {
    pub dice: Dice,
    pub putter: Putter,
    pub nodes: Vec<Rc<Node>>,
    pub files: u64,
    pub uploaded: Uploaded,
}

impl Client {
    async fn work(&mut self, until: Duration) {
        while turmoil::sim_elapsed().unwrap() < until {
            if self.dice.percent(50) {
                let gateway = *self.dice.pick(&FIVE);
                self.upload(&[gateway]).await;
            } else {
                self.delete().await;
            }
            let pause = self.dice.millis(0..600);
            self.putter.env.clock.sleep(pause).await;
        }
    }

    pub async fn upload(&self, gateways: &[NodeId]) {
        let (number, putter) = (self.dice.number(0..self.files), &self.putter);
        if let Some(video) = putter.put_through(gateways, &data_of(number)).await {
            self.uploaded.borrow_mut().push((video, number));
        }
    }

    pub async fn delete(&self) {
        let count = self.uploaded.borrow().len() as u64;
        if count == 0 {
            return;
        }
        let chosen = self.dice.number(0..count) as usize;
        let (video, _) = self.uploaded.borrow_mut().swap_remove(chosen);
        let change = Change::DeleteVideo { video_id: video.id };
        let outcome = self.propose(change).await;
        // If the first answer was lost, the group forgets it after 12 hours.
        let is_gone = [Outcome::VideoDeleted(video.id), Outcome::NoSuchVideo];
        assert!(is_gone.contains(&outcome), "{outcome:?}");
    }

    /// Asks one node after another until one of them answers.
    pub async fn propose(&self, change: Change) -> Outcome {
        let request_id = RequestId::from_bytes(self.dice.bytes());
        let env = &self.putter.env;
        loop {
            let change = change.clone();
            let asked = self
                .dice
                .pick(&self.nodes)
                .ask(async move |node: &Running| node.group.propose(request_id, change).await);
            if let Ok(Some(Ok(outcome))) = env.timeout(SOON, asked).await {
                return outcome;
            }
            env.clock.sleep(self.dice.millis(50..500)).await;
        }
    }
}

/// Returns how many copies the nodes deleted before the faults were over, and what the leaders
/// published.
fn run(run: &Run<Fault>, planted: Planted) -> (Deleted, Sent) {
    let mut builder = video_sim::builder(run.seed);
    builder.simulation_duration(FOREVER);
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();
    let dice = Dice::new(!run.seed.rotate_left(40));
    let sweeping = Sweeping {
        deletion: Deletion::Delete,
        mistake: planted.in_sweep,
        mistake_with_list: planted.in_list,
        longest_wait: Duration::from_millis(*dice.pick(&[0, 4, 40])),
        ..Sweeping::default()
    };
    let all = all_chunks();
    let silence = crate::short_silence();
    let mut cluster =
        Cluster::start_sweeping(&mut sim, run.seed, FIVE, silence, sweeping, all.clone());
    let log = RunLog::of_run(run);
    if let Some(log) = &log {
        cluster.let_leaders_publish(log);
    }
    let (fewest, deleted) = {
        let copies = cluster.copies.as_ref().unwrap();
        (copies.fewest(), copies.deleted())
    };

    let mut events = run.faults.iter().map(|fault| &fault.event);
    let loses_a_disk = events.any(|event| matches!(event, Event::ChangeDisk { .. }));
    let safe = if loses_a_disk { 1 } else { 2 };
    let end = run.faults.iter().map(Fault::end).max().unwrap_or_default();
    let (uploaded, finished) = (Uploaded::default(), Rc::new(Cell::new(0)));
    for number in 1..=CLIENTS {
        let mut client = Client {
            dice: Dice::new(!run.seed.rotate_left(8) ^ number),
            putter: Putter {
                env: Env::simulated(!run.seed.rotate_left(16) ^ (number + 10), SimDisk::new()),
                gateway: FIVE[0],
            },
            nodes: cluster.nodes.clone(),
            files: FILES,
            uploaded: Rc::clone(&uploaded),
        };
        let finished = Rc::clone(&finished);
        sim.client(format!("cli-{number}"), async move {
            client.work(end).await;
            finished.set(finished.get() + 1);
            Ok(())
        });
    }
    let nodes = cluster.nodes.clone();
    let env = Env::simulated(run.seed, SimDisk::new());
    sim.client("observer", async move {
        while finished.get() < CLIENTS {
            env.clock.sleep(POLL).await;
        }
        check_the_end(env, nodes, all, uploaded.take()).await;
        Ok(())
    });

    let mut faults = run.faults.iter().peekable();
    let mut deleted_before_the_end = None;
    while !sim.step().unwrap() {
        cluster.watch(&mut sim);
        while let Some(fault) = faults.next_if(|fault| fault.at <= sim.elapsed()) {
            cluster.inject(&mut sim, fault);
        }
        if deleted_before_the_end.is_none() && sim.elapsed() >= end {
            deleted_before_the_end = Some(deleted.get());
            cluster.end_faults();
        }
        let fewest = fewest.get();
        assert!(
            fewest >= safe,
            "rule 4: only {fewest} nodes have a live chunk"
        );
        assert!(sim.elapsed() < end + PATIENCE * 2, "the run does not end");
    }
    let published = log.map(|log| log.changes()).unwrap_or_default();
    (deleted_before_the_end.unwrap_or_default(), published)
}

/// Every chunk of a video is on its three homes, or on five while the video is hot, and a day later
/// no node has any other. `nodes` are those that are left.
pub async fn check_the_end(
    env: Env,
    nodes: Vec<Rc<Node>>,
    all: BTreeSet<ChunkId>,
    uploaded: Vec<(VideoInfo, u64)>,
) {
    let state = Clients::new(nodes.clone()).settle().await;
    for (video, file) in &uploaded {
        let saved = state.video(video.id);
        let is_video = saved.map(|saved| saved.kind.is_video());
        assert!(is_video.is_some(), "{video:?} is gone");
        assert_eq!(is_video, Some(*file != NO_VIDEO), "rule 9: {video:?}");
    }
    // Some have two videos: if the answer to a commit was lost and 12 hours went by, the client
    // needed a new upload.
    let (live, hot) = (live_chunks(&state), hot_chunks(&state));
    let start = env.clock.instant();
    let all_have = || all_homes_have_while_hot(&nodes, state.cluster_map(), &live, &hot);
    while !all_have().await {
        let waited = env.clock.instant() - start;
        assert!(waited < EVERY + SOON * 2, "some live chunks lack copies");
        env.clock.sleep(POLL).await;
    }

    for node in &nodes {
        node.pass_time(HOUR * 24);
    }
    let start = env.clock.instant();
    // A message of an upload or a repair can still have been on its way, and then its chunks are
    // younger.
    let is_old = |node: &Node, id: &ChunkId| {
        let store = node.store();
        store.is_some_and(|store| store.unused_for(*id) >= Some(HOUR * 24))
    };
    let is_left = |id: &ChunkId| nodes.iter().any(|node| is_old(node, id));
    while all.difference(&live).any(is_left) {
        let waited = env.clock.instant() - start;
        assert!(waited < EVERY + SOON * 3, "rule 8: a dead chunk is left");
        env.clock.sleep(POLL).await;
    }
    let has_moved = |id: &ChunkId| {
        let is_left = |node: &Rc<Node>| {
            let homes = homes_of(id, &hot);
            !is_one_of_the_homes(node.id, *id, state.cluster_map(), homes) && is_old(node, id)
        };
        nodes.iter().any(is_left)
    };
    while live.iter().any(has_moved) {
        let waited = env.clock.instant() - start;
        assert!(waited < EVERY * 2 + SOON * 3, "a moved copy is left");
        env.clock.sleep(POLL).await;
    }
    assert!(all_have().await);
    for (number, (video, file)) in uploaded.iter().enumerate() {
        let putter = Putter {
            env: env.clone(),
            gateway: nodes[number % nodes.len()].id,
        };
        assert!(putter.play(video).await == data_of(*file), "{video:?}");
    }
}

/// `VIDEO_MISTAKE` plants a mistake, to find a run that exposes it.
#[test]
fn no_sweep_takes_a_chunk_that_a_video_needs() {
    let planted = Planted::from_env();
    let (unneeded, moved) = (AtomicU32::new(0), AtomicU32::new(0));
    let all = Mutex::new(Sent::default());
    let runs = runs::check("sweeps", 0..40, draw, |drawn| {
        let (deleted, published) = run(drawn, planted);
        let mut all = all.lock().unwrap();
        *all = *all + published;
        unneeded.fetch_add(deleted.unneeded, Ordering::Relaxed);
        moved.fetch_add(deleted.moved, Ordering::Relaxed);
    });
    let (unneeded, moved) = (unneeded.into_inner() as usize, moved.into_inner() as usize);
    println!("{runs} runs deleted {unneeded} unneeded and {moved} moved copies between the faults");
    assert!(
        runs < 40 || (unneeded > runs * 5 && moved > 0),
        "{unneeded}, {moved}"
    );
    let published = all.into_inner().unwrap();
    println!("the leaders published {published:?}");
    assert!(
        runs < 40 || published.are_all_above(runs as u32 / 4),
        "{published:?}"
    );
}

/// In a process of its own, because each of them reads the name of its run.
#[test]
fn every_planted_mistake_of_a_sweep_is_caught() {
    runs::on_every_core(&Mistake::SWEEPS, |mistake| {
        let name = serde_json::to_value(mistake).unwrap();
        crate::check_mistake(MAIN_TEST, name.as_str().unwrap(), "rule 4");
    });
}

#[test]
fn a_seed_always_gives_the_same_sweeps() {
    crate::check_replays(0..5, draw, |drawn| {
        trace::of(|| run(drawn, Planted::default()))
    });
}
