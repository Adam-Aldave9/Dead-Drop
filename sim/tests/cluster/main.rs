//! Three nodes share their metadata while they crash and lose each other.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Clippy exempts test functions, but not their helpers"
)]

mod clients;
mod faults;
mod gateway;
mod history;
mod membership;
mod nodes;
mod playback;
mod rules;
mod uploads;

use std::{
    cell::RefCell,
    env,
    ops::Range,
    process::Command,
    rc::Rc,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use reel_meta::Mistake;
use reel_sim::{
    runs::{self, Run},
    trace,
};

use crate::{clients::Clients, faults::Fault, nodes::Cluster};

const BLOCK: u64 = 512;
/// The nodes must agree again this long after the last fault.
const RECOVERY: Duration = Duration::from_secs(60);

/// Returns how many disk jobs were cut short.
fn run(run: &Run<Fault>, mistake: Option<Mistake>) -> usize {
    let mut builder = reel_sim::builder(run.seed);
    builder.simulation_duration(Duration::MAX);
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();
    let mut cluster = Cluster::start(&mut sim, run.seed, mistake);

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
    clients.disk_jobs_cut_short()
}

const MAIN_TEST: &str = "nothing_is_lost_when_nodes_fail_at_random_moments";

/// `REEL_MISTAKE` plants a mistake, to find a run that exposes it.
#[test]
fn nothing_is_lost_when_nodes_fail_at_random_moments() {
    let mistake = env::var("REEL_MISTAKE").ok();
    let mistake = mistake.map(|name| serde_json::from_value(name.into()).unwrap());
    let disk_jobs_cut_short = AtomicUsize::new(0);
    let runs = runs::check("cluster", 0..100, faults::draw, |drawn| {
        disk_jobs_cut_short.fetch_add(run(drawn, mistake), Ordering::Relaxed);
    });
    let cut_short = disk_jobs_cut_short.into_inner();
    println!("{runs} runs cut {cut_short} disk jobs short");
    assert!(runs < 50 || cut_short > runs, "{cut_short}");
}

/// What gives a mistake away. openraft itself notices some of them.
fn symptom(mistake: Mistake) -> &'static str {
    match mistake {
        Mistake::ForgetVote => "must be greater than the leader id of last_log_id",
        Mistake::AcknowledgeUnsynced => "follower log reversion is not allowed",
        Mistake::TrustOwnAbsence | Mistake::ApplyRepeats | Mistake::TrustOwnClock => "rule 5",
    }
}

/// In a process of its own, because a panic inside of Raft can end that.
#[test]
fn every_planted_mistake_is_caught() {
    runs::on_every_core(&Mistake::ALL, |mistake| {
        let name = serde_json::to_value(mistake).unwrap();
        let name = name.as_str().unwrap();
        let replay = |mistake: Option<&str>| {
            let mut test = Command::new(env::current_exe().unwrap());
            test.args(["--exact", MAIN_TEST, "--nocapture"])
                .env("REEL_RUN", format!("mistakes/{name}"))
                .env_remove("REEL_MISTAKE")
                .envs(mistake.map(|mistake| ("REEL_MISTAKE", mistake)));
            let output = test.output().unwrap();
            let log = String::from_utf8_lossy(&output.stderr).into_owned();
            (output.status.success(), log)
        };
        let (passed, log) = replay(None);
        assert!(passed, "{name} fails without the mistake: {log}");
        let (passed, log) = replay(Some(name));
        assert!(!passed, "nothing noticed {name}");
        assert!(log.contains(symptom(*mistake)), "{name}: {log}");
    });
}

#[test]
fn a_seed_always_gives_the_same_run() {
    check_replays(0..10, |drawn| trace::of(|| run(drawn, None)));
}

fn check_replays(seeds: Range<u64>, trace: impl Fn(&Run<Fault>) -> Vec<String> + Sync) {
    let seeds: Vec<u64> = runs::chosen_seeds().unwrap_or(seeds).collect();
    runs::on_every_core(&seeds, |&seed| {
        let drawn = Run {
            seed,
            faults: faults::draw(seed),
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
