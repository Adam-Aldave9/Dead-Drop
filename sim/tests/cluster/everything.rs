//! Clients upload, play and delete the same few files on six nodes, while everything goes wrong that
//! three copies can survive.

use std::{
    cell::Cell,
    collections::VecDeque,
    rc::Rc,
    sync::{
        Mutex,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use http_body_util::BodyExt;
use hyper::{Method, StatusCode, body::Bytes};
use video_env::{Env, sim::SimDisk};
use video_sim::{
    dice::Dice,
    runs::{self, Run},
    trace,
};
use video_storage::{Deletion, Mistake};
use video_types::api::VideoInfo;

use crate::{
    faults::{self, Fault},
    nodes::{Cluster, FIVE, Node, SIX, Sweeping},
    repair::SOON,
    run_log::{RunLog, Sent},
    sweep::{
        Deleted,
        random::{
            BLOCK, CLIENTS, Client, FILES, PATIENCE, Planted, Uploaded, all_chunks, check_the_end,
            data_of,
        },
    },
    uploads::{FOREVER, Putter},
};

/// Every node reads all its chunks this often.
const CHECK_PERIOD: Duration = Duration::from_secs(5);

/// How often each thing happened.
#[derive(Debug, Clone, Copy, Default)]
struct Counts {
    permanent_faults: u32,
    plays: u32,
    deleted: Deleted,
    /// By the leaders.
    published: Sent,
}

struct Viewer {
    client: Client,
    uploading_since: Rc<Cell<Option<Duration>>>,
    plays: Rc<Cell<u32>>,
}

impl Viewer {
    async fn work(&mut self, until: Duration) {
        while turmoil::sim_elapsed().unwrap() < until {
            match self.client.dice.number(0..100) {
                0..40 => {
                    self.uploading_since.set(turmoil::sim_elapsed());
                    let mut gateways = SIX;
                    let first = self.client.dice.number(0..SIX.len() as u64);
                    gateways.rotate_left(first as usize);
                    self.client.upload(&gateways).await;
                    self.uploading_since.set(None);
                }
                40..75 => self.client.delete().await,
                _ => self.play().await,
            }
            let pause = self.client.dice.millis(0..600);
            self.client.putter.env.clock.sleep(pause).await;
        }
    }

    /// Any node may fail to answer, but none may answer with anything else.
    async fn play(&mut self) {
        let count = self.client.uploaded.borrow().len() as u64;
        if count == 0 {
            return;
        }
        let chosen = self.client.dice.number(0..count) as usize;
        let (video, file) = self.client.uploaded.borrow()[chosen].clone();
        self.client.putter.gateway = *self.client.dice.pick(&SIX);
        let putter = &self.client.putter;
        match putter.env.timeout(SOON, try_to_play(putter, &video)).await {
            Ok(Some(Played::Whole(data))) => {
                assert!(data == data_of(file), "{video:?} has other bytes");
                self.plays.set(self.plays.get() + 1);
            }
            Ok(Some(Played::Unknown)) => {
                let uploaded = self.client.uploaded.borrow();
                let is_left = uploaded.iter().any(|(left, _)| left.id == video.id);
                assert!(!is_left, "rule 2: {video:?} is gone");
            }
            Ok(None) | Err(_) => {}
        }
    }
}

enum Played {
    Whole(Bytes),
    Unknown,
}

async fn try_to_play(putter: &Putter, video: &VideoInfo) -> Option<Played> {
    let path = format!("/v1/videos/{}/original", video.id);
    let answer = putter.try_send(Method::GET, &path, Bytes::new()).await?;
    match answer.status() {
        StatusCode::OK => {
            let body = answer.into_body().collect().await.ok()?;
            Some(Played::Whole(body.to_bytes()))
        }
        StatusCode::NOT_FOUND => Some(Played::Unknown),
        status => {
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            None
        }
    }
}

fn run(run: &Run<Fault>, planted: Planted) -> Counts {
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
    let (silence, all) = (crate::short_silence(), all_chunks());
    let mut cluster =
        Cluster::start_sweeping(&mut sim, run.seed, SIX, silence, sweeping, all.clone());
    cluster.check_disks_within(CHECK_PERIOD);
    let log = RunLog::of_run(run);
    if let Some(log) = &log {
        cluster.let_leaders_publish(log);
    }
    let deleted = cluster.copies.as_ref().unwrap().deleted();

    let end = run.faults.iter().map(Fault::end).max().unwrap_or_default();
    let (uploaded, plays) = (Uploaded::default(), Rc::new(Cell::new(0)));
    for number in 1..=CLIENTS {
        let uploading_since = cluster.copies.as_mut().unwrap().uploading_since();
        let mut viewer = Viewer {
            client: Client {
                dice: Dice::new(!run.seed.rotate_left(8) ^ number),
                putter: Putter {
                    env: Env::simulated(!run.seed.rotate_left(16) ^ (number + 10), SimDisk::new()),
                    gateway: FIVE[0],
                },
                nodes: cluster.nodes.clone(),
                files: FILES,
                uploaded: Rc::clone(&uploaded),
            },
            uploading_since,
            plays: Rc::clone(&plays),
        };
        sim.client(format!("cli-{number}"), async move {
            viewer.work(end).await;
            Ok(())
        });
    }

    let (permanent, others): (VecDeque<_>, VecDeque<_>) = run
        .faults
        .iter()
        .cloned()
        .partition(|fault| fault.event.is_permanent());
    let mut waiting = [permanent, others];
    let mut counts = Counts::default();
    let mut has_ended = false;
    let mut has_observer = false;
    loop {
        let all_done = sim.step().unwrap();
        cluster.watch(&mut sim);
        let now = sim.elapsed();
        if now < end {
            for (faults, is_permanent) in waiting.iter_mut().zip([true, false]) {
                while let Some(fault) = faults.pop_front_if(|fault| {
                    fault.at <= now && (!is_permanent || cluster.can_bear(&sim, &fault.event))
                }) {
                    let has_happened = cluster.inject(&mut sim, &fault);
                    counts.permanent_faults += u32::from(is_permanent && has_happened);
                }
            }
        } else if !has_ended {
            has_ended = true;
            counts.deleted = deleted.get();
            cluster.end_faults();
        }
        let lacking = cluster.copies.as_ref().unwrap().lacking();
        assert!(
            lacking.is_empty(),
            "rule 1: a video needs {lacking:?}, which too few nodes have"
        );
        assert!(now < end + PATIENCE * 2, "the run does not end");
        if all_done && has_observer {
            break;
        }
        if all_done {
            has_observer = true;
            let absent = &cluster.absent;
            let nodes = cluster
                .nodes
                .iter()
                .filter(|node| !absent.contains(&node.id));
            let nodes: Vec<Rc<Node>> = nodes.cloned().collect();
            let (env, all) = (Env::simulated(run.seed, SimDisk::new()), all.clone());
            let uploaded = uploaded.take();
            sim.client("observer", async move {
                check_the_end(env, nodes, all, uploaded).await;
                Ok(())
            });
        }
    }
    counts.plays = plays.get();
    counts.published = log.map(|log| log.changes()).unwrap_or_default();
    counts
}

fn draw(seed: u64) -> Vec<Fault> {
    faults::with_log(seed, faults::draw_everything(seed))
}

const MAIN_TEST: &str = "everything::nothing_needed_is_lost_whatever_fails";

/// `VIDEO_MISTAKE` plants a mistake, to find a run that exposes it.
#[test]
fn nothing_needed_is_lost_whatever_fails() {
    let planted = Planted::from_env();
    let [permanent, plays, unneeded, moved] = [(); 4].map(|()| AtomicU32::new(0));
    let all = Mutex::new(Sent::default());
    let runs = runs::check("everything", 0..40, draw, |drawn| {
        let counts = run(drawn, planted);
        let mut all = all.lock().unwrap();
        *all = *all + counts.published;
        permanent.fetch_add(counts.permanent_faults, Ordering::Relaxed);
        plays.fetch_add(counts.plays, Ordering::Relaxed);
        unneeded.fetch_add(counts.deleted.unneeded, Ordering::Relaxed);
        moved.fetch_add(counts.deleted.moved, Ordering::Relaxed);
    });
    let counts = [permanent, plays, unneeded, moved].map(AtomicU32::into_inner);
    let [permanent, plays, unneeded, moved] = counts;
    println!(
        "{runs} runs had {permanent} permanent faults and {plays} whole videos, and deleted \
         {unneeded} unneeded and {moved} moved copies between the faults"
    );
    let enough = counts.iter().all(|count| *count as usize > runs / 2);
    assert!(runs < 40 || enough, "{counts:?}");
    let published = all.into_inner().unwrap();
    println!("the leaders published {published:?}");
    assert!(
        runs < 40 || published.are_all_above(runs as u32 / 4),
        "{published:?}"
    );
}

/// `sim/tests/repair/orders.rs` has the mistakes that random runs hardly ever notice.
#[test]
fn every_planted_mistake_is_caught_while_anything_fails() {
    let mistakes = [
        (Mistake::MoveWithoutAsking, "rule 1"),
        (Mistake::KeepDamaged, "some live chunks lack copies"),
        (Mistake::SkipDiskCheck, "some live chunks lack copies"),
    ];
    runs::on_every_core(&mistakes, |(mistake, symptom)| {
        let name = serde_json::to_value(mistake).unwrap();
        crate::check_mistake(MAIN_TEST, name.as_str().unwrap(), symptom);
    });
}

#[test]
fn a_seed_always_does_the_same_to_six_nodes() {
    crate::check_replays(0..4, draw, |drawn| {
        trace::of(|| run(drawn, Planted::default()))
    });
}
