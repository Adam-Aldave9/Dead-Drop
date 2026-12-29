//! Three nodes share their metadata while they crash and lose each other. Two more can use it.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

mod clients;
mod everything;
mod faults;
mod gateway;
mod growth;
mod history;
mod leases;
mod live_lists;
mod lost_nodes;
mod membership;
mod nodes;
mod outbox;
mod playback;
mod remote_reads;
mod repair;
mod rules;
mod run_log;
mod stand_ins;
mod sweep;
mod uploads;

use std::{
    cell::RefCell,
    env,
    ops::Range,
    process::Command,
    rc::Rc,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
    time::Duration,
};

use video_meta::{Mistake, SilenceLimits, State};
use video_sim::{
    runs::{self, Run},
    trace,
};

use turmoil::Sim;

use crate::{
    clients::Clients,
    faults::{Event, Fault},
    nodes::{Cluster, FIVE},
};

const BLOCK: u64 = 512;
/// The nodes must agree again this long after the last fault.
const RECOVERY: Duration = Duration::from_secs(60);

/// Returns how many disk jobs were cut short.
fn run(run: &Run<Fault>, mistake: Option<Mistake>) -> usize {
    let start = |sim: &mut Sim<'_>| Cluster::start(sim, run.seed, mistake);
    let (cut_short, _) = play(run, start);
    cut_short
}

/// Returns how often a node was marked Down. That is a little too high if one has lost its disk.
fn run_five(run: &Run<Fault>) -> u64 {
    let (_, state) = play(run, |sim| {
        Cluster::start_five(sim, run.seed, short_silence())
    });
    // Every node joins once. After that, only a node that is marked Down or loses its disk can
    // return.
    let changes = state.cluster_map().epoch.get() - FIVE.len() as u64;
    let mut events = run.faults.iter().map(|fault| &fault.event);
    let has_lost_a_disk = events.any(|event| matches!(event, Event::ChangeDisk { .. }));
    assert!(
        has_lost_a_disk || changes.is_multiple_of(2),
        "a change to the map was made twice"
    );
    changes / 2
}

/// Short enough for the faults of a run to go beyond both limits.
pub fn short_silence() -> SilenceLimits {
    SilenceLimits::new(Duration::from_secs(2), Duration::from_secs(4)).unwrap()
}

/// Returns how many disk jobs were cut short, and what all nodes know in the end.
fn play(run: &Run<Fault>, start: impl FnOnce(&mut Sim<'_>) -> Cluster) -> (usize, State) {
    let mut builder = video_sim::builder(run.seed);
    builder.simulation_duration(Duration::MAX);
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();
    let mut cluster = start(&mut sim);

    let end = run.faults.iter().map(Fault::end).max().unwrap_or_default();
    let clients = Rc::new(Clients::new(cluster.nodes.clone()));
    let state = Rc::new(RefCell::new(None));
    let output = Rc::clone(&state);
    let (working, seed) = (Rc::clone(&clients), run.seed);
    sim.client("clients", async move {
        working.work(seed, end).await;
        let state = working.settle().await;
        output.replace(Some(state));
        Ok(())
    });

    let mut faults = run.faults.iter().peekable();
    let mut ended = false;
    while !sim.step().unwrap() {
        cluster.watch(&mut sim);
        while let Some(fault) = faults.next_if(|fault| fault.at <= sim.elapsed()) {
            cluster.inject(&mut sim, fault);
        }
        if !ended && sim.elapsed() >= end {
            ended = true;
            cluster.end_faults();
        }
        assert!(
            sim.elapsed() < end + RECOVERY,
            "the nodes do not agree {RECOVERY:?} after the last fault"
        );
    }
    let (calls, state) = (clients.history.calls(), state.take().unwrap());
    tracing::info!(?calls, ?state, "all nodes agree");
    let failures = clients.history.failures();
    assert!(failures.is_empty(), "no disk had failed: {failures:#?}");
    rules::check(&calls, &state);
    (clients.disk_jobs_cut_short(), state)
}

const MAIN_TEST: &str = "nothing_is_lost_when_nodes_fail_at_random_moments";

/// `VIDEO_MISTAKE` plants a mistake, to find a run that exposes it.
#[test]
fn nothing_is_lost_when_nodes_fail_at_random_moments() {
    let mistake = env::var("VIDEO_MISTAKE").ok();
    let mistake = mistake.map(|name| serde_json::from_value(name.into()).unwrap());
    let disk_jobs_cut_short = AtomicUsize::new(0);
    let runs = runs::check("cluster", 0..100, faults::draw_with_lost_disks, |drawn| {
        disk_jobs_cut_short.fetch_add(run(drawn, mistake), Ordering::Relaxed);
    });
    let cut_short = disk_jobs_cut_short.into_inner();
    println!("{runs} runs cut {cut_short} disk jobs short");
    assert!(runs < 50 || cut_short > runs, "{cut_short}");
}

/// Clients also use the two nodes that keep no metadata.
#[test]
fn nothing_is_lost_when_five_nodes_fail_at_random_moments() {
    let times_down = AtomicU64::new(0);
    let runs = runs::check(
        "five",
        0..60,
        faults::draw_for_five_with_lost_disks,
        |drawn| {
            times_down.fetch_add(run_five(drawn), Ordering::Relaxed);
        },
    );
    let times_down = times_down.into_inner();
    println!("{runs} runs marked a node Down {times_down} times");
    assert!(runs < 50 || times_down > runs as u64, "{times_down}");
}

/// What gives a mistake away. openraft itself notices some of them.
fn symptom(mistake: Mistake) -> &'static str {
    match mistake {
        Mistake::ForgetVote => "must be greater than the leader id of last_log_id",
        Mistake::AcknowledgeUnsynced => "follower log reversion is not allowed",
        Mistake::TrustOwnAbsence | Mistake::ApplyRepeats | Mistake::TrustOwnClock => "rule 5",
        Mistake::ListTooEarly | Mistake::ListOnlyPublished => "rule 4",
        Mistake::AcceptAnyToken | Mistake::CountTokensPerJob | Mistake::LeaseForever => "rule 3",
        Mistake::RenewWithOwnTool => "two nodes disagree",
        Mistake::RenewLeased => "is live: true",
        Mistake::MarkTooEarly => "the reader missed",
        Mistake::JobForEveryFile => "rule 9",
    }
}

fn test_that_notices(mistake: Mistake) -> &'static str {
    match mistake {
        Mistake::ForgetVote
        | Mistake::AcknowledgeUnsynced
        | Mistake::TrustOwnAbsence
        | Mistake::ApplyRepeats
        | Mistake::TrustOwnClock => MAIN_TEST,
        Mistake::ListTooEarly => sweep::MAIN_TEST,
        Mistake::ListOnlyPublished
        | Mistake::AcceptAnyToken
        | Mistake::CountTokensPerJob
        | Mistake::LeaseForever
        | Mistake::RenewWithOwnTool
        | Mistake::RenewLeased
        | Mistake::JobForEveryFile => leases::MAIN_TEST,
        Mistake::MarkTooEarly => outbox::MAIN_TEST,
    }
}

/// In a process of its own, because a panic inside of Raft can end that.
#[test]
fn every_planted_mistake_is_caught() {
    runs::on_every_core(&Mistake::ALL, |mistake| {
        let name = serde_json::to_value(mistake).unwrap();
        let test = test_that_notices(*mistake);
        check_mistake(test, name.as_str().unwrap(), symptom(*mistake));
    });
}

/// The run that is saved for this mistake must pass without it, and fail with it.
fn check_mistake(test: &str, name: &str, symptom: &str) {
    let replay = |mistake: Option<&str>| {
        let mut replay = Command::new(env::current_exe().unwrap());
        replay
            .args(["--exact", test, "--nocapture"])
            .env("VIDEO_RUN", format!("mistakes/{name}"))
            .env_remove("VIDEO_MISTAKE")
            .envs(mistake.map(|mistake| ("VIDEO_MISTAKE", mistake)));
        let output = replay.output().unwrap();
        let log = String::from_utf8_lossy(&output.stderr).into_owned();
        (output.status.success(), log)
    };
    let (passed, log) = replay(None);
    assert!(passed, "{name} fails without the mistake: {log}");
    let (passed, log) = replay(Some(name));
    assert!(!passed, "nothing noticed {name}");
    assert!(log.contains(symptom), "{name}: {log}");
}

#[test]
fn a_seed_always_gives_the_same_run() {
    let draw = faults::draw_with_lost_disks;
    check_replays(0..10, draw, |drawn| trace::of(|| run(drawn, None)));
    check_replays(0..5, faults::draw_for_five_with_lost_disks, |drawn| {
        trace::of(|| run_five(drawn))
    });
}

fn check_replays(
    seeds: Range<u64>,
    draw: impl Fn(u64) -> Vec<Fault> + Sync,
    trace: impl Fn(&Run<Fault>) -> Vec<String> + Sync,
) {
    let seeds: Vec<u64> = runs::chosen_seeds().unwrap_or(seeds).collect();
    runs::on_every_core(&seeds, |&seed| {
        let drawn = Run {
            seed,
            faults: draw(seed),
        };
        let json = serde_json::to_string(&drawn).unwrap();
        let read: Run<Fault> = serde_json::from_str(&json).unwrap();
        assert_eq!(drawn, read);
        let [first, second] = [&drawn, &read].map(&trace);
        let differs = first
            .iter()
            .zip(&second)
            .find(|(first, second)| first != second);
        assert_eq!(differs, None, "seed {seed}");
        assert_eq!(first.len(), second.len(), "seed {seed}");
    });
}
