//! Whoever reads the events of videos and nodes sees each one once and in order, whatever happens to
//! the nodes and the log.

use std::{
    cell::RefCell,
    collections::BTreeMap,
    env,
    fmt::Debug,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use video_env::{Env, sim::SimDisk};
use video_events::{Faults, MemoryLog};
use video_meta::{LogEvent, Mistake, State, apply};
use video_sim::{
    dice::Dice,
    millis,
    runs::{self, Run, on_every_core},
    trace,
};
use video_types::{
    Change, ClusterEvent, Command, Event, EventLog, EventNumber, LogPosition, Logged, NodeId,
    Offset, Outcome, Partition, Record, Reply, Target, Topic, VideoEvent, VideoId,
};

use crate::{
    clients::Clients,
    faults::{self, Fault, LAST},
    lost_nodes::{DOWN, SUSPECT},
    membership::{Act, FOREVER, Script, play_with},
    nodes::{Cluster, FIVE, Node},
    short_silence,
};

pub const MAIN_TEST: &str = "outbox::a_reader_sees_every_event_once_and_in_order";

const BLOCK: u64 = 512;
/// A lost event holds up the later ones for 10 seconds.
const TIME_TO_CATCH_UP: Duration = Duration::from_mins(20);
const POLL: Duration = Duration::from_millis(50);
/// The analytics node reads the log without a pause, so what is there arrives at once.
const NOTHING_LEFT: Duration = Duration::from_secs(1);

/// What the outbox of a cluster would hold if nobody ever took anything out of it.
#[derive(Default)]
pub struct AllEvents {
    state: State,
    last: LogPosition,
}

impl AllEvents {
    /// Call this after every step. No node can then have an entry that nobody has applied.
    pub fn read(&mut self, nodes: &[Rc<Node>]) {
        let applied = nodes.iter().flat_map(|node| node.take_applied());
        let new = applied.filter(|(position, ..)| *position > self.last);
        let new: BTreeMap<_, _> = new.map(|(position, entry, _)| (position, entry)).collect();
        for (position, mut entry) in new {
            self.last = position;
            if let Command::MarkPublished { through, .. } = &mut entry.command {
                *through = EventNumber::default();
            }
            apply(&mut self.state, position, entry);
        }
    }

    fn by_topic(&self) -> (Vec<Logged<VideoEvent>>, Vec<Logged<ClusterEvent>>) {
        let (mut videos, mut changes) = (Vec::new(), Vec::new());
        for event in self.state.outbox().events() {
            match event.change {
                LogEvent::Video(change) => videos.push(with(event, change)),
                LogEvent::Cluster(change) => changes.push(with(event, change)),
            }
        }
        (videos, changes)
    }
}

fn with<E>(event: Logged<LogEvent>, change: E) -> Logged<E> {
    Logged {
        cluster: event.cluster,
        number: event.number,
        at: event.at,
        change,
    }
}

/// How the events reached the log.
#[derive(Debug, Clone, Copy, Default)]
struct Arrivals {
    events: usize,
    /// More than one time.
    again: usize,
    /// After a later one was there already.
    late: usize,
}

/// Reads a topic from its start, by the same rule as the analytics node.
async fn read<E>(env: &Env, log: &dyn EventLog, arrivals: &mut Arrivals) -> Vec<Logged<E>>
where
    E: Clone + PartialEq + Debug,
    Logged<E>: Event,
{
    let (mut offset, mut seen) = (Offset::default(), Vec::<Logged<E>>::new());
    let topic = Logged::<E>::TOPIC;
    let mut last = None;
    while let Ok(records) = env
        .timeout(NOTHING_LEFT, log.read(topic, Partition::new(0), offset))
        .await
    {
        for record in records.unwrap() {
            offset = record.offset.next();
            let event = Logged::<E>::from_bytes(&record.event).unwrap();
            let is_new = seen.last().is_none_or(|last| event.number > last.number);
            arrivals.again += usize::from(!is_new);
            arrivals.late += usize::from(last.is_some_and(|last| event.number < last));
            last = Some(event.number);
            if is_new {
                seen.push(event);
            }
        }
    }
    arrivals.events += seen.len();
    seen
}

async fn until_empty(env: &Env, nodes: &[Rc<Node>]) {
    let start = env.clock.instant();
    loop {
        let states: Vec<_> = nodes.iter().filter_map(|node| node.state()).collect();
        let is_done =
            |state: &State| state.outbox().cluster().is_some() && state.outbox().waiting() == 0;
        if !states.is_empty() && states.iter().all(is_done) {
            return;
        }
        let waited = env.clock.instant() - start;
        assert!(waited < TIME_TO_CATCH_UP, "events still wait: {states:?}");
        env.clock.sleep(POLL).await;
    }
}

/// Waits until every event is out, and compares what a reader sees with what has happened.
async fn check(
    env: &Env,
    log: &dyn EventLog,
    nodes: &[Rc<Node>],
    all: &RefCell<AllEvents>,
) -> Arrivals {
    until_empty(env, nodes).await;
    let mut arrivals = Arrivals::default();
    let videos = read::<VideoEvent>(env, log, &mut arrivals).await;
    let changes = read::<ClusterEvent>(env, log, &mut arrivals).await;
    let (expected_videos, expected_changes) = all.borrow().by_topic();
    compare(&videos, &expected_videos);
    compare(&changes, &expected_changes);
    arrivals
}

fn compare<E: PartialEq + Debug>(seen: &[Logged<E>], expected: &[Logged<E>]) {
    let missed: Vec<_> = expected
        .iter()
        .filter(|event| !seen.contains(event))
        .collect();
    assert!(missed.is_empty(), "the reader missed {missed:#?}");
    assert_eq!(seen, expected, "the reader saw something else");
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum Happening {
    /// Nobody reaches the log for this long.
    Log {
        #[serde(with = "millis")]
        at: Duration,
        #[serde(with = "millis")]
        log_away: Duration,
    },
    Node(Fault),
}

impl Happening {
    fn at(&self) -> Duration {
        match self {
            Self::Log { at, .. } => *at,
            Self::Node(fault) => fault.at,
        }
    }

    fn end(&self) -> Duration {
        match self {
            Self::Log { at, log_away } => *at + *log_away,
            Self::Node(fault) => fault.end(),
        }
    }
}

/// The log goes away in half of the runs, once or more often.
fn draw(seed: u64) -> Vec<Happening> {
    let faults = faults::draw_for_five_with_lost_disks(seed);
    let mut all: Vec<_> = faults.into_iter().map(Happening::Node).collect();
    let dice = Dice::new(seed.rotate_left(36));
    if dice.percent(50) {
        let mut at = dice.millis(0..10_000);
        while at < LAST {
            let log_away = dice.millis(100..8_000);
            all.push(Happening::Log { at, log_away });
            at += log_away + dice.millis(500..8_000);
        }
    }
    all.sort_by_key(Happening::at);
    all
}

fn new_log(seed: u64, faults: Faults) -> Arc<MemoryLog> {
    let env = Env::simulated(seed.rotate_left(44), SimDisk::new());
    Arc::new(MemoryLog::new(env, faults))
}

fn run(run: &Run<Happening>, mistake: Option<Mistake>) -> Arrivals {
    let mut builder = video_sim::builder(run.seed);
    builder.simulation_duration(FOREVER);
    builder.fs().block_size(BLOCK);
    let mut sim = builder.build();
    let dice = Dice::new(!run.seed.rotate_left(36));
    let log = new_log(
        run.seed,
        Faults {
            longest_delay: Duration::from_millis(*dice.pick(&[5, 100, 1_500])),
            lost: *dice.pick(&[0, 3, 10]),
            unanswered: *dice.pick(&[0, 3, 10]),
            repeated: *dice.pick(&[0, 10]),
        },
    );
    let shared = Arc::clone(&log) as Arc<_>;
    let mut cluster =
        Cluster::start_five_with_events(&mut sim, run.seed, short_silence(), &shared, mistake);
    let all = Rc::new(RefCell::new(AllEvents::default()));
    cluster.all_events = Some(Rc::clone(&all));

    let end = run.faults.iter().map(Happening::end).max();
    let end = end.unwrap_or_default();
    let clients = Rc::new(Clients::new(cluster.nodes.clone()));
    let (output, seed) = (Rc::new(RefCell::new(None)), run.seed);
    let (arrivals, reading) = (Rc::clone(&output), Arc::clone(&log));
    let nodes = cluster.nodes.clone();
    sim.client("clients", async move {
        clients.work(seed, end).await;
        clients.settle().await;
        let env = Env::simulated(seed, SimDisk::new());
        let checked = check(&env, &*reading, &nodes, &all).await;
        arrivals.replace(Some(checked));
        Ok(())
    });

    let mut faults = run.faults.iter().peekable();
    let (mut returns, mut ended) = (None, false);
    while !sim.step().unwrap() {
        cluster.watch(&mut sim);
        let now = sim.elapsed();
        while let Some(happening) = faults.next_if(|happening| happening.at() <= now) {
            match happening {
                Happening::Log { .. } => {
                    log.stop();
                    returns = Some(happening.end());
                }
                Happening::Node(fault) => drop(cluster.inject(&mut sim, fault)),
            }
        }
        if returns.is_some_and(|at| at <= now) {
            returns = None;
            log.start();
        }
        if !ended && now >= end {
            ended = true;
            cluster.end_faults();
        }
        assert!(now < end + TIME_TO_CATCH_UP * 2, "the nodes do not agree");
    }
    output.take().unwrap()
}

/// `VIDEO_MISTAKE` plants a mistake, to find a run that exposes it.
#[test]
fn a_reader_sees_every_event_once_and_in_order() {
    let mistake = env::var("VIDEO_MISTAKE").ok();
    let mistake = mistake.map(|name| serde_json::from_value(name.into()).unwrap());
    let total = Mutex::new(Arrivals::default());
    let runs = runs::check("outbox", 0..60, draw, |drawn| {
        let arrivals = run(drawn, mistake);
        let mut total = total.lock().unwrap();
        total.events += arrivals.events;
        total.again += arrivals.again;
        total.late += arrivals.late;
    });
    let total = total.into_inner().unwrap();
    println!("{runs} runs: {total:?}");
    let enough = total.events > runs * 20 && total.again > runs && total.late > 0;
    assert!(runs < 50 || enough, "{total:?}");
}

#[test]
fn a_seed_always_gives_the_same_events() {
    on_every_core(&[0, 1, 2, 3], |&seed| {
        let drawn = Run {
            seed,
            faults: draw(seed),
        };
        let json = serde_json::to_string(&drawn).unwrap();
        assert_eq!(drawn, serde_json::from_str(&json).unwrap());
        let [first, second] = [(); 2].map(|()| trace::of(|| run(&drawn, None)));
        assert!(first == second, "seed {seed}");
    });
}

struct Stage {
    script: Rc<Script>,
    log: Arc<dyn EventLog>,
    all: Rc<RefCell<AllEvents>>,
}

/// Five nodes that all publish to `log`.
fn play(seed: u64, log: Arc<dyn EventLog>, test: impl AsyncFnOnce(Stage) + 'static) {
    let all = Rc::new(RefCell::new(AllEvents::default()));
    let silence = video_meta::SilenceLimits::new(SUSPECT, DOWN).unwrap();
    let start = |sim: &mut turmoil::Sim<'_>| {
        let mut cluster = Cluster::start_five_with_events(sim, seed, silence, &log, None);
        cluster.all_events = Some(Rc::clone(&all));
        cluster
    };
    let (log, all) = (Arc::clone(&log), Rc::clone(&all));
    play_with(seed, start, async move |script| {
        let stage = Stage { script, log, all };
        stage.until_on().await;
        test(stage).await;
    });
}

impl Stage {
    async fn sleep(&self, time: Duration) {
        self.script.env.clock.sleep(time).await;
    }

    async fn until_on(&self) {
        self.script.map(&FIVE, FIVE.len()).await;
        let is_on = async || {
            let states = self.script.nodes.iter().filter_map(|node| node.state());
            let mut clusters = states.map(|state| state.outbox().cluster());
            clusters.all(|cluster| cluster.is_some()).then_some(())
        };
        self.script.until("the outbox is on", is_on).await;
    }

    async fn save_a_video(&self) -> VideoId {
        let upload = self.script.open_upload(FIVE[3]).await;
        self.script.commit(FIVE[3], upload.id).await
    }

    async fn delete(&self, video_id: VideoId) {
        let delete = Change::DeleteVideo { video_id };
        let deleted = self.script.propose(FIVE[4], delete).await;
        assert!(
            matches!(deleted, Outcome::VideoDeleted(_) | Outcome::NoSuchVideo),
            "{deleted:?}"
        );
    }

    async fn check(&self) -> Arrivals {
        let env = &self.script.env;
        // Whoever was away is back on the map, which is an event as well.
        self.script.map(&FIVE, FIVE.len()).await;
        self.sleep(DOWN).await;
        check(env, &*self.log, &self.script.nodes, &self.all).await
    }
}

/// Before the entry is written down, before its event is published, while it is published, and
/// before that is marked.
fn moments() -> Vec<Duration> {
    (0..2_600).step_by(40).map(Duration::from_millis).collect()
}

fn slow() -> Faults {
    Faults {
        longest_delay: Duration::from_millis(600),
        ..Faults::default()
    }
}

#[test]
fn a_leader_can_die_at_any_moment() {
    let (again, once) = (AtomicUsize::new(0), AtomicUsize::new(0));
    on_every_core(&moments(), |&moment| {
        let arrivals = Rc::new(RefCell::new(Arrivals::default()));
        let output = Rc::clone(&arrivals);
        let seed = moment.as_millis() as u64;
        play(seed, new_log(seed, slow()), async move |stage| {
            let first = stage.save_a_video().await;
            let leader = stage.script.leader().await;
            let kill = async {
                stage.sleep(moment).await;
                stage.script.act(Act::Kill(leader));
            };
            let work = async {
                stage.save_a_video().await;
                stage.delete(first).await;
                stage.save_a_video().await;
            };
            tokio::join!(kill, work);
            stage.sleep(DOWN * 2).await;
            stage.script.act(Act::Start(leader));
            output.replace(stage.check().await);
        });
        let count = if arrivals.take().again > 0 {
            &again
        } else {
            &once
        };
        count.fetch_add(1, Ordering::Relaxed);
    });
    let (again, once) = (again.into_inner(), once.into_inner());
    println!("events came again in {again} runs, and all came once in {once}");
    assert!(again > 0 && once > 0);
}

/// It still reaches the log, but no other node.
#[test]
fn an_old_leader_can_go_on_beside_the_new_one() {
    let late = AtomicUsize::new(0);
    on_every_core(&moments(), |&moment| {
        let arrivals = Rc::new(RefCell::new(Arrivals::default()));
        let output = Rc::clone(&arrivals);
        let seed = moment.as_millis() as u64;
        play(seed, new_log(seed, slow()), async move |stage| {
            let mut videos = Vec::new();
            for _ in 0..4 {
                videos.push(stage.save_a_video().await);
            }
            for video in &videos[..2] {
                stage.delete(*video).await;
            }
            let leader = stage.script.leader().await;
            stage.sleep(moment).await;
            stage.script.act(Act::CutOff(leader, DOWN * 3));
            for video in &videos[2..] {
                stage.delete(*video).await;
            }
            stage.save_a_video().await;
            stage.sleep(DOWN * 4).await;
            output.replace(stage.check().await);
        });
        late.fetch_add(arrivals.take().late, Ordering::Relaxed);
    });
    let late = late.into_inner();
    println!("{late} events came after a later one was there");
    assert!(late > 0);
}

/// The nodes go on without it, and lose their leader and then everyone meanwhile.
#[test]
fn events_wait_for_hours_while_the_log_is_away() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        let log = new_log(seed, Faults::default());
        let switch = Arc::clone(&log);
        play(seed, log, async move |stage| {
            let status = async |node: NodeId| stage.script.status(node).await.outbox.unwrap();
            let before = stage.save_a_video().await;
            stage.sleep(Duration::from_secs(5)).await;
            let idle = status(FIVE[3]).await;
            assert_eq!((idle.waiting, idle.oldest_millis_ago), (0, None));

            switch.stop();
            stage.delete(before).await;
            for _ in 0..5 {
                stage.save_a_video().await;
            }
            stage.sleep(Duration::from_secs(60)).await;
            let leader = stage.script.leader().await;
            stage.script.act(Act::Kill(leader));
            stage.sleep(DOWN * 2).await;
            stage.save_a_video().await;
            stage.script.act(Act::Start(leader));
            stage.sleep(DOWN).await;
            for node in FIVE {
                stage.script.act(Act::Start(node));
            }
            stage.sleep(DOWN).await;
            stage.script.map(&FIVE, FIVE.len()).await;

            for node in &stage.script.nodes {
                node.pass_time(Duration::from_hours(5));
            }
            stage.sleep(DOWN).await;
            stage.script.leader().await;
            let away = status(FIVE[4]).await;
            assert!(away.waiting >= 7, "{away:?}");
            let age = Duration::from_millis(away.oldest_millis_ago.unwrap());
            assert!(age > Duration::from_hours(5), "{away:?}");
            assert_eq!(away.dropped, 0);

            switch.start();
            stage.check().await;
            let after = status(FIVE[3]).await;
            assert_eq!((after.waiting, after.oldest_millis_ago), (0, None));
        });
    });
}

/// Never answers the first few times, although it has stored the event.
struct Hangs {
    log: Arc<MemoryLog>,
    left: AtomicUsize,
    has_hung: AtomicBool,
}

impl EventLog for Hangs {
    fn offer(&self, topic: Topic, to: Target, event: Bytes) {
        self.log.offer(topic, to, event);
    }

    fn publish(&self, topic: Topic, to: Target, event: Bytes) -> Reply<'_, ()> {
        Box::pin(async move {
            self.log.publish(topic, to, event).await?;
            let left = self
                .left
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(1)
                });
            if left.is_ok() {
                self.has_hung.store(true, Ordering::Relaxed);
                std::future::pending::<()>().await;
            }
            Ok(())
        })
    }

    fn partitions(&self, topic: Topic) -> Reply<'_, Vec<Partition>> {
        self.log.partitions(topic)
    }

    fn read(&self, topic: Topic, partition: Partition, from: Offset) -> Reply<'_, Vec<Record>> {
        self.log.read(topic, partition, from)
    }
}

#[test]
fn a_log_that_never_answers_does_not_hold_up_events_forever() {
    let log = Arc::new(Hangs {
        log: new_log(1, Faults::default()),
        left: AtomicUsize::new(3),
        has_hung: AtomicBool::new(false),
    });
    let hanging = Arc::clone(&log);
    play(1, log, async move |stage| {
        stage.save_a_video().await;
        stage.save_a_video().await;
        let arrivals = stage.check().await;
        assert!(hanging.has_hung.load(Ordering::Relaxed));
        assert!(arrivals.again >= 3, "{arrivals:?}");
    });
}
