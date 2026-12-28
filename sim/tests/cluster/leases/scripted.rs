//! Orders of events that random runs hardly ever have, with the real limits.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::time::Instant;
use video_meta::{SilenceLimits, State};
use video_sim::runs::on_every_core;
use video_storage::Deletion;
use video_types::{
    Change, ChunkId, Heat, JobId, JobOutput, JobReport, JobResult, Jobs, LeaseToken, NodeId,
    Outcome, Quality, ReportAnswer, RequestId, Task, TimeWindow, ToolVersion, VideoId, WorkerId,
    api::{ClusterStatus, Health, WorkerStatus},
};

use super::{
    fake_tools::{Fates, chunks_made_from, older},
    ledger::Ledger,
    random::{all_chunks, object_of, watch},
    workers::{Number, Tools, Trouble, WorkerHost, Workers},
};
use crate::{
    lost_nodes::{DOWN, SUSPECT},
    membership::{Act, FOREVER, Script, play_with},
    nodes::{Cluster, FIVE, NODES, Running, Sweeping},
    repair::{EVERY, Library, SIZE, SOON},
    sweep::{HOUR, random::Planted},
    uploads::file,
};

const STEP: Duration = Duration::from_millis(20);
/// A lease is over after 30 seconds, and the leader looks once a second.
const RUNS_AGAIN: Duration = Duration::from_secs(35);
const VIDEOS: u64 = 3;
/// Longer than an entry takes to get to the other nodes and back.
const LEAD: Duration = Duration::from_millis(240);

struct Stage {
    library: Library,
    script: Rc<Script>,
    workers: Vec<Rc<WorkerHost>>,
    ledger: Rc<RefCell<Ledger>>,
    /// The fewest copies that a chunk in use has had, also on nodes that are down.
    fewest: Rc<Cell<u32>>,
}

/// Each job takes between these two numbers of milliseconds.
fn play(seed: u64, workers: Number, takes: (u64, u64), test: impl AsyncFnOnce(Stage) + 'static) {
    play_with_tools(&ToolVersion::current(), seed, workers, takes, test);
}

/// The nodes and the workers are built for `tool` until the test updates them.
fn play_with_tools(
    tool: &ToolVersion,
    seed: u64,
    workers: Number,
    (fastest, slowest): (u64, u64),
    test: impl AsyncFnOnce(Stage) + 'static,
) {
    let tools = Tools {
        fates: Fates::AllWork,
        fastest,
        slowest,
        failures: 0,
    };
    let started = Rc::new(Cell::new(None));
    let output = Rc::clone(&started);
    let start = |sim: &mut turmoil::Sim<'_>| {
        let silence = SilenceLimits::new(SUSPECT, DOWN).unwrap();
        let sweeping = Sweeping {
            deletion: Deletion::Delete,
            mistake_with_list: Planted::from_env().in_list,
            ..Sweeping::default()
        };
        let files = (0..VIDEOS).map(|number| file(number, SIZE));
        let chunks = all_chunks(files, &[older(), ToolVersion::current()]);
        let mut cluster = Cluster::start_sweeping(sim, seed, FIVE, silence, sweeping, chunks);
        let workers = Workers::start(sim, seed, workers, tools);
        let fewest = cluster.copies.as_ref().unwrap().fewest();
        output.set(Some((
            workers.hosts.clone(),
            Rc::clone(&workers.ledger),
            fewest,
        )));
        for node in &cluster.nodes {
            node.tool.replace(tool.clone());
        }
        for worker in &workers.hosts {
            worker.tool.replace(tool.clone());
        }
        cluster.workers = Some(workers);
        cluster
    };
    play_with(seed, start, async move |script| {
        let (workers, ledger, fewest) = started.take().unwrap();
        let library = Library::new(Rc::clone(&script), seed, FIVE.len()).await;
        test(Stage {
            library,
            script,
            workers,
            ledger,
            fewest,
        })
        .await;
    });
}

impl Stage {
    async fn sleep(&self, time: Duration) {
        self.script.env.clock.sleep(time).await;
    }

    /// Returns how long it took.
    async fn until(&self, goal: &str, limit: Duration, done: impl Fn(&State) -> bool) -> Duration {
        let clock = &self.script.env.clock;
        let start = clock.instant();
        loop {
            let leader = self.script.nodes.iter().find(|node| node.leads());
            let state = leader.and_then(|leader| leader.state());
            if state.as_ref().is_some_and(&done) {
                return clock.instant() - start;
            }
            let waited = clock.instant() - start;
            assert!(waited < limit, "not {goal} after {waited:?}: {state:?}");
            clock.sleep(STEP).await;
        }
    }

    async fn until_all_done(&self, limit: Duration) {
        let is_done = |state: &State| {
            let videos = state.videos();
            state.jobs().next().is_none() && videos.len() == self.library.videos.len()
        };
        self.until("done", limit, is_done).await;
    }

    /// The jobs that this worker has, whether it knows it or not.
    fn leases_of(&self, worker: Number) -> Vec<(JobId, LeaseToken)> {
        let id = self.workers[worker].id.get();
        // The others hear of a lease a little later.
        let mut nodes = self.script.nodes.iter();
        let state = nodes
            .find(|node| node.leads())
            .and_then(|node| node.state());
        let leases = state.iter().flat_map(State::jobs).flat_map(|queued| {
            let leases = queued.state.leases();
            leases.map(|lease| (queued.job.id, lease))
        });
        let own = leases.filter(|(_, lease)| Some(lease.worker) == id);
        own.map(|(job, lease)| (job, lease.token)).collect()
    }

    /// Waits until this worker has stored what a job makes and wants to report it.
    async fn until_held(&self, worker: Number) -> (JobReport, BTreeSet<ChunkId>) {
        loop {
            let live = self.leases_of(worker);
            for report in self.workers[worker].reports.made() {
                if let JobResult::Done(JobOutput::Encoded(encoded)) = &report.result
                    && live.contains(&(report.job_id, report.token))
                {
                    let segments = encoded.segments.iter().map(|segment| segment.chunk);
                    let chunks = segments.chain([encoded.init]).collect();
                    return (report, chunks);
                }
            }
            self.sleep(STEP).await;
        }
    }

    /// Asks a node that keeps no metadata, as the web page may do. Returns how long it took.
    async fn until_shown(
        &self,
        goal: &str,
        limit: Duration,
        done: impl Fn(&ClusterStatus) -> bool,
    ) -> Duration {
        let clock = &self.script.env.clock;
        let start = clock.instant();
        loop {
            let status = self.script.status(FIVE[4]).await;
            let waited = clock.instant() - start;
            if done(&status) {
                return waited;
            }
            assert!(waited < limit, "not {goal} after {waited:?}: {status:?}");
            clock.sleep(STEP).await;
        }
    }

    /// Whether the page shows these workers and no others, each with the jobs that it has.
    fn shows(&self, status: &ClusterStatus, workers: &[Number]) -> bool {
        let shown = status.workers.iter();
        let shown: BTreeSet<_> = shown.map(|worker| (worker.id, worker.jobs.len())).collect();
        let expected = workers.iter().map(|&number| {
            let id = self.workers[number].id.get().unwrap();
            (id, self.leases_of(number).len())
        });
        shown == expected.collect()
    }

    async fn until_planned(&self) {
        let is_planned = |state: &State| state.jobs().count() > 1;
        self.until("planned", RUNS_AGAIN, is_planned).await;
    }

    /// As if it had been on its way for all this time.
    async fn report(&self, report: JobReport) -> ReportAnswer {
        let leader = self.script.leader().await;
        let request_id = RequestId::from_bytes(self.script.env.random_bytes());
        let send = async move |node: &Running| {
            Jobs::report(node.metadata(), request_id, report)
                .await
                .unwrap()
        };
        self.script.node(leader).ask(send).await.unwrap()
    }

    /// Starts the metadata nodes again with these tools, one after another.
    async fn update_nodes(&self, tool: &ToolVersion) {
        for node in NODES {
            self.script.node(node).tool.replace(tool.clone());
            self.script.act(Act::Start(node));
            self.sleep(SOON).await;
        }
    }

    fn update_worker(&self, worker: Number, tool: &ToolVersion) {
        self.workers[worker].tool.replace(tool.clone());
        let restart = Trouble::Kill(Duration::ZERO);
        self.script.act(Act::Worker(worker, restart));
    }

    /// Uploads a video, and freezes the old worker once it has planned it. Then updates everything
    /// else, so that nobody can do the jobs of the plan.
    async fn leave_old_jobs(&mut self, old: Number, new: Number) {
        self.workers[new].freeze();
        self.library.upload(FIVE[3]).await;
        self.until_planned().await;
        self.workers[old].freeze();
        self.update_worker(new, &ToolVersion::current());
        self.update_nodes(&ToolVersion::current()).await;
        self.script.leader().await;
    }

    fn renewed(&self) -> u32 {
        self.ledger.borrow().counts().renewed
    }

    /// Returns when a leader first renewed a job.
    async fn until_renewed(&self) -> Instant {
        let clock = &self.script.env.clock;
        let start = clock.instant();
        while self.renewed() == 0 {
            assert!(
                clock.instant() - start < RUNS_AGAIN * 2,
                "nothing is renewed"
            );
            clock.sleep(Duration::from_millis(1)).await;
        }
        clock.instant()
    }

    async fn watch_all(&self) {
        for (video, data) in &self.library.videos {
            let original = object_of(data).id();
            for quality in [360, 720].map(Quality::new) {
                let watched = watch(&self.script.env, video.id, original, quality).await;
                assert!(watched.is_some(), "{:?} in {quality}", video.id);
            }
        }
    }
}

fn moments(count: u32, apart: Duration) -> Vec<Duration> {
    (0..count).map(|step| apart * step).collect()
}

/// With its jobs at any stage: leased, running, stored or reported.
#[test]
fn the_jobs_of_a_dead_worker_run_again_within_35_seconds() {
    let runs = moments(48, Duration::from_millis(60));
    let had_jobs = AtomicUsize::new(0);
    on_every_core(&runs, |&moment| {
        let had = Rc::new(Cell::new(0));
        let output = Rc::clone(&had);
        play(1, 2, (300, 900), async move |mut stage| {
            let other = Rc::clone(&stage.workers[1]);
            other.freeze();
            stage.library.upload(FIVE[0]).await;
            stage.sleep(moment).await;
            stage.script.act(Act::Worker(0, Trouble::Kill(FOREVER)));
            other.thaw();
            // A lease can still be on its way.
            let settled = Duration::from_secs(1);
            stage.sleep(settled).await;
            let lost = stage.leases_of(0);
            let run_again = |state: &State| {
                let mut lost = lost.iter();
                lost.all(|(job, old)| {
                    state.job(*job).is_none_or(|queued| {
                        let mut leases = queued.state.leases();
                        leases.any(|lease| lease.token != *old)
                    })
                })
            };
            let limit = RUNS_AGAIN - settled;
            let took = stage.until("running again", limit, run_again).await;
            // A job can run again sooner, if its last report was still on the way or it was slow.
            if took > SOON {
                output.set(lost.len());
            }
            stage.until_all_done(RUNS_AGAIN).await;
            stage.watch_all().await;
        });
        had_jobs.fetch_add(had.get(), Ordering::Relaxed);
    });
    let had_jobs = had_jobs.into_inner();
    println!("{had_jobs} jobs had to wait until their lease was over");
    assert!(had_jobs > runs.len() / 2, "{had_jobs}");
}

#[derive(Debug, Clone, Copy)]
enum Away {
    Frozen,
    CutOffFromTheLeader,
}

/// Others finish its jobs meanwhile. Once it is back, it drops them and takes new ones.
#[test]
fn a_worker_that_was_away_for_longer_than_its_lease_goes_on_with_other_jobs() {
    let runs = [Away::Frozen, Away::CutOffFromTheLeader].into_iter();
    let runs = runs.flat_map(|away| (1..=6).map(move |seed| (seed, away)));
    on_every_core(&runs.collect::<Vec<_>>(), |&(seed, away)| {
        play(seed, 2, (500, 1_000), async move |mut stage| {
            let other = Rc::clone(&stage.workers[1]);
            other.freeze();
            stage.library.upload(FIVE[0]).await;
            // Nobody helps with the sound, however long it takes.
            let has_sound = |state: &State| {
                let mut jobs = state.jobs();
                jobs.any(|queued| {
                    let is_running = queued.state.leases().next().is_some();
                    is_running && matches!(queued.job.task, Task::Sound { .. })
                })
            };
            stage.until("making the sound", RUNS_AGAIN, has_sound).await;
            let lasts = RUNS_AGAIN + SOON;
            stage.script.act(Act::Worker(
                0,
                match away {
                    Away::Frozen => Trouble::Freeze(lasts),
                    Away::CutOffFromTheLeader => Trouble::HideFromLeader(lasts),
                },
            ));
            stage.sleep(STEP).await;
            other.thaw();
            stage.until_all_done(lasts).await;
            let lost = stage.ledger.borrow().counts().lost;
            assert!(lost > 0, "{away:?}: nobody noticed");
            stage.sleep(lasts).await;
            assert_eq!(stage.leases_of(0), []);

            stage.script.act(Act::Worker(1, Trouble::Kill(FOREVER)));
            stage.library.upload(FIVE[1]).await;
            stage.until_all_done(RUNS_AGAIN).await;
            assert_eq!(stage.ledger.borrow().counts().lost, lost);
            stage.watch_all().await;
        });
    });
}

fn find(status: &ClusterStatus, id: WorkerId) -> Option<&WorkerStatus> {
    status.workers.iter().find(|worker| worker.id == id)
}

/// To the leader, a worker that starts again is a new one.
#[test]
fn the_page_shows_a_worker_until_it_was_silent_for_30_seconds() {
    on_every_core(&[1, 2, 3, 4, 5, 6], |&seed| {
        play(seed, 2, (8_000, 12_000), async move |mut stage| {
            stage.library.upload(FIVE[0]).await;
            stage.until_planned().await;
            let are_busy = |status: &ClusterStatus| {
                let mut workers = status.workers.iter();
                workers.all(|worker| worker.jobs.len() == 2) && stage.shows(status, &[0, 1])
            };
            stage.until_shown("busy", SOON, are_busy).await;

            let old = stage.workers[0].id.get().unwrap();
            let down = Duration::from_secs(10);
            let clock = &stage.script.env.clock;
            let killed = clock.instant();
            stage.script.act(Act::Worker(0, Trouble::Kill(down)));
            let is_suspected = |status: &ClusterStatus| {
                let old = find(status, old).unwrap();
                old.health == Health::NotResponding && old.jobs.len() == 2
            };
            stage.until_shown("suspected", down, is_suspected).await;
            let suspected = clock.instant() - killed;
            let word = Duration::from_secs(1)..Duration::from_secs(2);
            assert!(suspected > SUSPECT - word.end && suspected < SUSPECT + word.start);

            let is_back = |status: &ClusterStatus| {
                let new = stage.workers[0].id.get().filter(|new| *new != old);
                new.is_some_and(|new| find(status, new).is_some())
            };
            let both = |status: &ClusterStatus| is_back(status) && find(status, old).is_some();
            stage
                .until_shown("back beside the old one", down, both)
                .await;
            let is_gone = |status: &ClusterStatus| find(status, old).is_none();
            stage.until_shown("gone", RUNS_AGAIN, is_gone).await;
            let gone = clock.instant() - killed;
            let limit = Duration::from_secs(30);
            assert!(
                gone > limit - word.end && gone < limit + word.start,
                "{gone:?}"
            );
            let has_no_lease = |state: &State| {
                let mut leases = state.jobs().flat_map(|queued| queued.state.leases());
                leases.all(|lease| lease.worker != old)
            };
            stage.until("without a lease", word.end, has_no_lease).await;

            stage.library.upload(FIVE[3]).await;
            let leader = stage.script.leader().await;
            stage.script.act(Act::Kill(leader));
            let has_changed =
                |status: &ClusterStatus| status.leader.is_some_and(|new| new != leader);
            stage
                .until_shown("led by another", RUNS_AGAIN, has_changed)
                .await;
            let shows_both = |status: &ClusterStatus| {
                assert!(find(status, old).is_none());
                stage.shows(status, &[0, 1])
            };
            let took = stage.until_shown("complete again", SOON, shows_both).await;
            assert!(took < Duration::from_secs(3), "{took:?}");
            stage.until_all_done(RUNS_AGAIN * 4).await;
            let are_idle = |status: &ClusterStatus| {
                let mut workers = status.workers.iter();
                workers.all(|worker| worker.jobs.is_empty()) && stage.shows(status, &[0, 1])
            };
            stage.until_shown("idle", SOON, are_idle).await;
        });
    });
}

/// So many leases a worker only heard of because it asked again.
fn asked_again(stage: &Stage, worker: Number) -> usize {
    let leased = stage.workers[worker].reports.leased().into_iter();
    leased.filter(|(_, times)| *times > 1).count()
}

/// Also those that the leader has just granted, while the answer is still on its way.
#[test]
fn a_worker_that_is_asked_to_stop_gives_its_jobs_back() {
    let moments = moments(72, Duration::from_millis(25)).into_iter();
    let runs = moments.flat_map(|moment| [1, 2, 3].map(|seed| (seed, moment)));
    let unheard = AtomicUsize::new(0);
    on_every_core(&runs.collect::<Vec<_>>(), |&(seed, moment)| {
        let seen = Rc::new(Cell::new(0));
        let output = Rc::clone(&seen);
        play(seed, 2, (300, 900), async move |mut stage| {
            stage.library.upload(FIVE[0]).await;
            stage.sleep(moment).await;
            stage.script.act(Act::Worker(0, Trouble::Stop(FOREVER)));
            stage.until_all_done(SOON * 2).await;
            let counts = stage.ledger.borrow().counts();
            assert_eq!((counts.lost, counts.failed), (0, 0), "{counts:?}");
            output.set(asked_again(&stage, 0));
            stage.watch_all().await;
        });
        unheard.fetch_add(seen.get(), Ordering::Relaxed);
    });
    let unheard = unheard.into_inner();
    println!("{unheard} leases were given back that the worker had not heard of");
    assert!(unheard > 0);
}

/// The next leader hears of the open request, or the lease ends by itself.
#[test]
fn a_leader_that_dies_as_a_worker_stops_leaves_no_job_behind() {
    let moments = moments(48, Duration::from_millis(40)).into_iter();
    let delays = [0, 5, 20].map(Duration::from_millis).into_iter();
    let runs = moments.zip(delays.cycle());
    let runs = runs.flat_map(|(moment, delay)| [2, 3, 4].map(|seed| (seed, moment, delay)));
    let unheard = AtomicUsize::new(0);
    on_every_core(&runs.collect::<Vec<_>>(), |&(seed, moment, delay)| {
        let seen = Rc::new(Cell::new(0));
        let output = Rc::clone(&seen);
        play(seed, 2, (300, 900), async move |mut stage| {
            stage.library.upload(FIVE[0]).await;
            stage.sleep(moment).await;
            let leader = stage.script.leader().await;
            stage.script.act(Act::Worker(0, Trouble::Stop(FOREVER)));
            stage.sleep(delay).await;
            stage.script.act(Act::Kill(leader));
            stage.until_all_done(RUNS_AGAIN + SOON * 2).await;
            assert_eq!(stage.ledger.borrow().counts().failed, 0);
            output.set(asked_again(&stage, 0));
            stage.script.act(Act::Start(leader));
            stage.watch_all().await;
        });
        unheard.fetch_add(seen.get(), Ordering::Relaxed);
    });
    let unheard = unheard.into_inner();
    println!("the stopping worker heard of {unheard} leases because it asked again");
    assert!(unheard > 0);
}

/// Two workers ask for jobs at that time, and there is more than one that they could get. If the
/// answer to a request was lost, its repeat must lead to the same job. The worker would otherwise
/// not know of its lease, and lose it.
#[test]
fn a_leader_that_dies_as_it_hands_out_jobs_costs_no_lease() {
    // The leader dies this soon after it has written down a lease, counted from the first one.
    let delays = [0, 4, 8].map(Duration::from_millis);
    let grants = (1..=4).flat_map(|grant| delays.map(|delay| (grant, delay)));
    let runs = grants.flat_map(|(grant, delay)| (1..=8).map(move |seed| (seed, grant, delay)));
    let (lost_answers, both_repeated) = (AtomicUsize::new(0), AtomicUsize::new(0));
    on_every_core(&runs.collect::<Vec<_>>(), |&(seed, grant, delay)| {
        let seen = Rc::new(Cell::new((0, false)));
        let output = Rc::clone(&seen);
        play(seed, 2, (50, 400), async move |mut stage| {
            let leader = stage.script.leader().await;
            let others: Vec<NodeId> = FIVE.into_iter().filter(|node| *node != leader).collect();
            stage.library.upload(others[0]).await;
            stage.library.upload(others[1]).await;
            let granted = loop {
                let granted = [0, 1].map(|worker| stage.leases_of(worker));
                let granted = granted.iter().flatten().map(|(_, token)| *token);
                let granted: BTreeSet<_> = granted.collect();
                if granted.last() >= Some(&LeaseToken::new(grant)) {
                    break granted;
                }
                stage.sleep(Duration::from_millis(1)).await;
            };
            stage.sleep(delay).await;
            stage.script.act(Act::Kill(leader));
            stage.until_all_done(Duration::from_secs(25)).await;
            let counts = stage.ledger.borrow().counts();
            assert_eq!((counts.lost, counts.late), (0, 0), "{counts:?}");
            stage.script.act(Act::Start(leader));
            stage.watch_all().await;

            let repeated = stage.workers.iter().map(|worker| {
                let leased = worker.reports.leased().into_iter();
                leased.filter(|(_, times)| *times > 1).collect::<Vec<_>>()
            });
            let repeated: Vec<_> = repeated.collect();
            let lost_answers = repeated.iter().flatten();
            let lost_answers = lost_answers.filter(|(token, _)| granted.contains(token));
            let both_repeated = repeated.iter().all(|leases| !leases.is_empty());
            output.set((lost_answers.count(), both_repeated));
        });
        let (lost, both) = seen.get();
        lost_answers.fetch_add(lost, Ordering::Relaxed);
        both_repeated.fetch_add(both.into(), Ordering::Relaxed);
    });
    let lost_answers = lost_answers.into_inner();
    let both_repeated = both_repeated.into_inner();
    println!(
        "{lost_answers} leases were granted by a leader that died before the worker had its answer, \
         and in {both_repeated} runs both workers asked the next leader again"
    );
    assert!(lost_answers > 0 && both_repeated > 0);
}

/// A worker stores its output and freezes. The video is deleted, its output is swept, and the same
/// file is uploaded again. Another worker has the same job when the first one wakes up.
#[test]
fn a_result_from_before_the_file_was_uploaded_again_does_not_count() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        play(seed, 2, (50, 400), async move |mut stage| {
            let [first, second] = [0, 1].map(|number| Rc::clone(&stage.workers[number]));
            second.freeze();
            stage.library.upload(FIVE[0]).await;
            stage.until_planned().await;
            first.reports.hold(true);
            let (report, chunks) = stage.until_held(0).await;
            first.freeze();
            stage.library.delete_last().await;
            stage.script.pass_time(HOUR * 24);
            stage.script.until_copies(&chunks, 0, EVERY + SOON).await;

            stage.library.upload(FIVE[1]).await;
            second.thaw();
            stage.until_planned().await;
            second.reports.hold(true);
            let has_a_lease = |state: &State| {
                let job = state.job(report.job_id);
                job.is_some_and(|queued| queued.state.leases().next().is_some())
            };
            stage.until("leased again", RUNS_AGAIN, has_a_lease).await;
            assert_eq!(stage.report(report).await, ReportAnswer::LeaseOver);
            first.thaw();
            first.reports.hold(false);
            stage.sleep(SOON).await;
            second.reports.hold(false);
            stage.until_all_done(RUNS_AGAIN * 2).await;
            stage.watch_all().await;
        });
    });
}

/// A worker stores its output and stays in touch, but its report is on its way for 25 hours. By then,
/// the output is swept.
#[test]
fn a_result_that_comes_a_day_late_does_not_count() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        play(seed, 1, (50, 400), async move |mut stage| {
            let worker = Rc::clone(&stage.workers[0]);
            stage.library.upload(FIVE[0]).await;
            stage.until_planned().await;
            worker.reports.hold(true);
            let (report, chunks) = stage.until_held(0).await;
            let script = &stage.script;
            script.until_no_question_is_on_its_way(&chunks).await;
            stage.script.pass_time(HOUR * 25);
            stage.script.until_copies(&chunks, 0, EVERY + SOON).await;
            assert_eq!(stage.report(report).await, ReportAnswer::LeaseOver);
            worker.reports.hold(false);
            stage.until_all_done(RUNS_AGAIN).await;
            let counts = stage.ledger.borrow().counts();
            assert!(counts.failed > 0 && counts.late > 0, "{counts:?}");
            stage.watch_all().await;
        });
    });
}

/// When a leader first renews a job after [`Stage::leave_old_jobs`], if nothing disturbs it. A run
/// with the same seed gets there at the same moment.
fn first_renewal(seed: u64) -> Duration {
    let first = Rc::new(Cell::new(Duration::ZERO));
    let output = Rc::clone(&first);
    play_with_tools(&older(), seed, 2, (300, 900), async move |mut stage| {
        let start = stage.script.env.clock.instant();
        stage.leave_old_jobs(0, 1).await;
        output.set(stage.until_renewed().await - start);
        stage.until_all_done(RUNS_AGAIN * 2).await;
        stage.watch_all().await;
    });
    first.get()
}

/// Around the first renewal: before it is written, on its way to the others, committed or done.
#[test]
fn a_leader_that_dies_as_it_renews_jobs_leaves_none_behind() {
    let runs = Mutex::new(Vec::new());
    on_every_core(&[1, 2, 3, 4], |&seed| {
        let first = first_renewal(seed);
        let moments = (0..12).map(|step| first + LEAD * step / 8 - LEAD);
        let mut runs = runs.lock().unwrap();
        runs.extend(moments.map(|moment| (seed, moment)));
    });
    let (before, after) = (AtomicUsize::new(0), AtomicUsize::new(0));
    on_every_core(&runs.into_inner().unwrap(), |&(seed, moment)| {
        let was_renewed = Rc::new(Cell::new(false));
        let output = Rc::clone(&was_renewed);
        play_with_tools(&older(), seed, 2, (300, 900), async move |mut stage| {
            let start = stage.script.env.clock.instant();
            stage.leave_old_jobs(0, 1).await;
            let leader = stage.script.leader().await;
            let passed = stage.script.env.clock.instant() - start;
            stage.sleep(moment - passed).await;
            stage.script.act(Act::Kill(leader));
            stage.sleep(STEP).await;
            output.set(stage.renewed() > 0);
            stage.until_all_done(RUNS_AGAIN * 3).await;
            stage.script.act(Act::Start(leader));
            stage.watch_all().await;
        });
        let count = if was_renewed.get() { &after } else { &before };
        count.fetch_add(1, Ordering::Relaxed);
    });
    let (before, after) = (before.into_inner(), after.into_inner());
    println!("the leader died {before} times before and {after} times after the first renewal");
    assert!(before > 0 && after > 0);
}

/// It still holds leases, and asks for more jobs, just as the leader renews those that wait.
#[test]
fn an_old_worker_that_wakes_up_as_jobs_are_renewed_does_no_harm() {
    let runs = Mutex::new(Vec::new());
    on_every_core(&[1, 2], |&seed| {
        let first = first_renewal(seed).as_millis() as i64;
        let seconds = (-15..=15).map(|step| step * 100);
        let moments = seconds.chain((-10..=10).map(|step| step * 4));
        let moments = moments.map(|after| Duration::from_millis((first + after) as u64));
        runs.lock()
            .unwrap()
            .extend(moments.map(|moment| (seed, moment)));
    });
    let (in_time, late) = (AtomicUsize::new(0), AtomicUsize::new(0));
    on_every_core(&runs.into_inner().unwrap(), |&(seed, moment)| {
        let was_renewed = Rc::new(Cell::new(false));
        let output = Rc::clone(&was_renewed);
        play_with_tools(&older(), seed, 2, (300, 900), async move |mut stage| {
            let start = stage.script.env.clock.instant();
            stage.leave_old_jobs(0, 1).await;
            let passed = stage.script.env.clock.instant() - start;
            stage.sleep(moment - passed).await;
            stage.workers[0].thaw();
            stage.until_all_done(RUNS_AGAIN * 2).await;
            stage.watch_all().await;
            output.set(stage.renewed() > 0);
        });
        let count = if was_renewed.get() { &late } else { &in_time };
        count.fetch_add(1, Ordering::Relaxed);
    });
    let (in_time, late) = (in_time.into_inner(), late.into_inner());
    println!("the old worker did all jobs in {in_time} runs, and jobs were renewed in {late}");
    assert!(in_time > 0 && late > 0);
}

/// Its result creates jobs for the old tools, although nobody else has them any more.
#[test]
fn a_plan_that_an_old_worker_makes_after_the_update_is_carried_out() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        play_with_tools(&older(), seed, 2, (300, 900), async move |mut stage| {
            let old = Rc::clone(&stage.workers[0]);
            stage.workers[1].freeze();
            old.reports.hold(true);
            stage.library.upload(FIVE[3]).await;
            stage.sleep(SOON).await;
            stage.update_worker(1, &ToolVersion::current());
            stage.update_nodes(&ToolVersion::current()).await;
            stage.sleep(RUNS_AGAIN).await;
            assert_eq!(stage.renewed(), 0, "the old worker is still there");
            old.reports.hold(false);
            stage.until_planned().await;
            stage.script.act(Act::Worker(0, Trouble::Kill(FOREVER)));
            stage.until_all_done(RUNS_AGAIN * 2).await;
            assert!(stage.renewed() > 0);
            stage.watch_all().await;
        });
    });
}

/// The jobs get their old IDs back, so only the token tells a late result from a new one.
#[test]
fn a_result_from_before_an_update_that_was_taken_back_does_not_count() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        play_with_tools(&older(), seed, 2, (50, 400), async move |mut stage| {
            let [first, second] = [0, 1].map(|number| Rc::clone(&stage.workers[number]));
            second.freeze();
            stage.library.upload(FIVE[3]).await;
            stage.until_planned().await;
            first.reports.hold(true);
            let (report, _) = stage.until_held(0).await;
            stage.script.act(Act::Worker(0, Trouble::Kill(FOREVER)));

            second.reports.hold(true);
            stage.update_worker(1, &ToolVersion::current());
            stage.update_nodes(&ToolVersion::current()).await;
            let is_renewed = |state: &State| state.job(report.job_id).is_none();
            stage.until("renewed", RUNS_AGAIN * 2, is_renewed).await;
            stage.update_worker(1, &older());
            stage.update_nodes(&older()).await;
            let is_back = |state: &State| state.job(report.job_id).is_some();
            stage.until("back", RUNS_AGAIN * 2, is_back).await;

            assert_eq!(stage.report(report).await, ReportAnswer::LeaseOver);
            second.reports.hold(false);
            stage.until_all_done(RUNS_AGAIN * 2).await;
            stage.watch_all().await;
        });
    });
}

impl Stage {
    async fn set_heat(&self, video_id: VideoId, heat: Heat, window: u64) {
        let change = Change::SetHot {
            video_id,
            heat,
            window: TimeWindow::new(window),
        };
        let outcome = self.script.propose(FIVE[4], change).await;
        assert_eq!(outcome, Outcome::HeatSet);
    }

    /// Waits until so many nodes have each chunk of the renditions, and three have every other one.
    async fn until_made_has(&self, copies: usize, made: &BTreeSet<ChunkId>, limit: Duration) {
        let mut others = all_chunks(self.library.files(), &[ToolVersion::current()]);
        others.retain(|id| !made.contains(id));
        let made_have = self.script.until_copies(made, made.len() * copies, limit);
        let others_have = self.script.until_copies(&others, others.len() * 3, limit);
        tokio::join!(made_have, others_have);
    }

    async fn lose(&self, node: NodeId, after: Duration, lasts: Duration) {
        self.sleep(after).await;
        self.script.act(Act::Kill(node));
        self.sleep(lasts).await;
        self.script.act(Act::Start(node));
    }
}

/// The node dies before the decision, while it is written down or while the copies move. It is either
/// back at once, or the others have to do without it for a while.
#[test]
fn a_processed_video_turns_hot_and_cools_while_a_node_dies() {
    #[derive(Debug, Clone, Copy)]
    enum Victim {
        Leader,
        Other(NodeId),
    }
    let victims = [Victim::Leader, Victim::Other(FIVE[3])].into_iter();
    let outages = [SOON, DOWN + EVERY];
    let runs = victims.flat_map(|victim| outages.map(|lasts| (victim, lasts)));
    let runs = runs.flat_map(|(victim, lasts)| {
        let moments = [0, 20, 60, 150, 600].map(Duration::from_millis);
        moments.map(|moment| (victim, lasts, moment))
    });
    on_every_core(&runs.collect::<Vec<_>>(), |&(victim, lasts, moment)| {
        play(1, 2, (50, 400), async move |mut stage| {
            stage.library.upload(FIVE[0]).await;
            stage.library.upload(FIVE[1]).await;
            stage.until_all_done(RUNS_AGAIN).await;
            let (video, data) = &stage.library.videos[0];
            let video = video.id;
            let original = object_of(data).id();
            let made = chunks_made_from(original, &[ToolVersion::current()]);
            let made: BTreeSet<_> = made.into_iter().collect();
            let limit = EVERY * 2 + SOON;
            let unused = HOUR * 24;
            stage.script.pass_time(unused);
            stage.until_made_has(3, &made, limit).await;
            stage.fewest.set(u32::MAX);

            for (heat, window, copies) in [(Heat::Hot, 1, 5), (Heat::Cool, 2, 3)] {
                let victim = match victim {
                    Victim::Leader => stage.script.leader().await,
                    Victim::Other(node) => node,
                };
                tokio::join!(
                    stage.set_heat(video, heat, window),
                    stage.lose(victim, moment, lasts),
                    stage.watch_all(),
                );
                stage.script.until_down(&FIVE, &[]).await;
                // To a node that starts again, its copies count as used just now.
                stage.script.pass_time(unused);
                stage.until_made_has(copies, &made, limit).await;
                let shown = match heat {
                    Heat::Hot => [(video, Some(0))].into(),
                    Heat::Cool => BTreeMap::new(),
                };
                let is_shown = |status: &ClusterStatus| status.hot_videos == shown;
                stage.until_shown("complete", limit, is_shown).await;
                stage.watch_all().await;
            }
            assert_eq!(stage.fewest.get(), 3);
        });
    });
}

#[test]
fn a_hot_video_can_be_deleted() {
    on_every_core(&[1, 2], |&seed| {
        play(seed, 2, (50, 400), async move |mut stage| {
            stage.library.upload(FIVE[0]).await;
            stage.library.upload(FIVE[1]).await;
            stage.until_all_done(RUNS_AGAIN).await;
            let (video, data) = stage.library.videos.last().unwrap();
            let made = chunks_made_from(object_of(data).id(), &[ToolVersion::current()]);
            let made: BTreeSet<_> = made.into_iter().collect();
            stage.set_heat(video.id, Heat::Hot, 1).await;
            let count = made.len();
            stage.script.until_copies(&made, count * 5, SOON * 2).await;
            let original = stage.library.delete_last().await;
            let is_gone = |status: &ClusterStatus| status.hot_videos.is_empty();
            stage.until_shown("gone", SOON, is_gone).await;
            stage.script.pass_time(HOUR * 24);
            for chunks in [&made, &original] {
                stage.script.until_copies(chunks, 0, EVERY + SOON).await;
            }
            stage.watch_all().await;
        });
    });
}
