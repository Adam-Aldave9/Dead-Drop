//! The promises, and what Kafka may do meanwhile: be away from the start, crash or freeze.

use std::{cell::Cell, ops::Range, sync::Arc, time::Duration};

use bytes::Bytes;
use reel_env::Env;
use reel_events::KafkaLog;
use reel_sim::trace::logged;
use reel_types::{Offset, Partition, StoreError, Target, Topic};

use crate::{
    Log, PROMISES,
    broker::Broker,
    promises::{contents, end, read},
};

const TOPIC: Topic = Topic::ClusterEvents;
const FIRST: Partition = Partition::new(0);
const TO: Target = Target::Partition(FIRST);
const SECOND: Duration = Duration::from_secs(1);
const A_MILLISECOND: Duration = Duration::from_millis(1);
/// Kafka needs a few seconds to start.
const SOON: Duration = Duration::from_secs(60);
/// A test that hangs has to end by itself, or else its container stays.
const LONGEST: Duration = Duration::from_secs(240);

/// Runs the test beside the loop that creates the topics.
fn with_kafka<F: Future<Output = ()>>(test: impl FnOnce(Env, Log, Broker) -> F) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let env = Env::real();
        let broker = Broker::create(&env).await;
        let log = Arc::new(KafkaLog::new(env.clone(), &broker.address).unwrap());
        tokio::select! {
            () = log.keep_topics() => panic!("the loop has ended"),
            ended = env.timeout(LONGEST, test(env.clone(), Arc::clone(&log) as Log, broker)) => {
                ended.unwrap();
            }
        }
        let start = env.clock.instant();
        log.close().await;
        let took = env.clock.instant() - start;
        println!("closed after {took:?}");
        assert!(took < SECOND * 3, "{took:?}");
    });
}

async fn until_ready(env: &Env, log: &Log) {
    let ready = async {
        while log.partitions(TOPIC).await.is_err() {
            env.clock.sleep(SECOND / 10).await;
        }
    };
    env.timeout(SOON, ready).await.unwrap();
}

/// How long each of the offers took.
struct Offers {
    env: Env,
    log: Log,
    took: Vec<Duration>,
}

impl Offers {
    fn new(env: &Env, log: &Log) -> Self {
        Self {
            env: env.clone(),
            log: Arc::clone(log),
            took: Vec::new(),
        }
    }

    fn send(&mut self, events: Range<u32>) {
        for event in events {
            let event = event.to_string().into();
            let start = self.env.clock.instant();
            self.log.offer(TOPIC, TO, event);
            self.took.push(self.env.clock.instant() - start);
        }
    }

    /// Nearly all of them have to take less than a millisecond. The computer may have stopped the
    /// test during the others.
    fn check(mut self, when: &str) {
        self.took.sort_unstable();
        let count = self.took.len();
        assert!(count >= 1_000);
        let (usual, longest) = (self.took[count * 99 / 100], self.took[count - 1]);
        println!("{when}: 99% of {count} offers in {usual:?}, the longest {longest:?}");
        assert!(usual < A_MILLISECOND, "{when}: {usual:?}");
    }
}

async fn publish(log: &Log, event: &str) -> Result<(), StoreError> {
    log.publish(TOPIC, TO, event.to_owned().into()).await
}

fn numbers(range: Range<u32>) -> Vec<Bytes> {
    range.map(|n| n.to_string().into()).collect()
}

#[test]
#[ignore = "needs Docker"]
fn kafka_keeps_every_promise() {
    with_kafka(async |env, log, broker| {
        broker.start();
        until_ready(&env, &log).await;
        for (name, promise) in PROMISES {
            println!("{name}");
            promise(env.clone(), Arc::clone(&log)).await;
        }
    });
}

#[test]
#[ignore = "needs Docker"]
fn a_node_starts_without_kafka_and_its_events_arrive_later() {
    with_kafka(async |env, log, broker| {
        let mut offers = Offers::new(&env, &log);
        offers.send(0..1_000);
        offers.check("before the first start");
        let start = env.clock.instant();
        let (published, partitions) = tokio::join!(publish(&log, "lost"), log.partitions(TOPIC));
        assert!(matches!(published, Err(StoreError::Unavailable(_))));
        assert!(matches!(partitions, Err(StoreError::Unavailable(_))));
        let took = env.clock.instant() - start;
        assert!((SECOND * 9..SECOND * 13).contains(&took), "{took:?}");

        let reader = read(&log, TOPIC, FIRST, Offset::default(), 1_000);
        let (records, ()) = tokio::join!(env.timeout(SOON, reader), async { broker.start() });
        assert_eq!(contents(&records.unwrap()), numbers(0..1_000));
        publish(&log, "stored").await.unwrap();
    });
}

#[test]
#[ignore = "needs Docker"]
fn a_crash_of_more_than_a_minute_loses_only_the_oldest_events() {
    const AWAY: u32 = 66;
    const EACH_SECOND: u32 = 20;
    const ALL: u32 = AWAY * EACH_SECOND;
    let missing = Cell::new(0);
    let crash = async |env: Env, log: Log, broker: Broker| {
        broker.start();
        until_ready(&env, &log).await;
        let next = end(&env, &log, TOPIC, FIRST).await;
        broker.kill();
        let away = async {
            let offers = async {
                let mut offers = Offers::new(&env, &log);
                for first in (0..ALL).step_by(EACH_SECOND as usize) {
                    offers.send(first..first + EACH_SECOND);
                    env.clock.sleep(SECOND).await;
                }
                offers.check("during a crash");
            };
            let (lost, ()) = tokio::join!(publish(&log, "lost"), offers);
            assert!(matches!(lost, Err(StoreError::Unavailable(_))));
            broker.start();
            until_ready(&env, &log).await;
            publish(&log, "stored").await.unwrap();
            env.clock.instant()
        };
        let reader = async {
            let records = log.read(TOPIC, FIRST, next).await;
            (records, env.clock.instant())
        };
        let ((waited, read_at), back_at) = tokio::join!(reader, away);
        // The errors of a whole minute do not hold it up.
        assert!(read_at < back_at + SECOND * 20);

        let last = end(&env, &log, TOPIC, FIRST).await;
        let count = usize::try_from(last.get() - next.get()).unwrap();
        let records = read(&log, TOPIC, FIRST, next, count).await;
        assert_eq!(records[0], waited.unwrap()[0]);
        let mut offered = contents(&records[..count - 1]);
        // Offered and published events do not wait for each other.
        offered.retain(|event| event != "stored");
        assert_eq!(offered.len(), count - 2);
        let first = ALL - u32::try_from(offered.len()).unwrap();
        let second = first / EACH_SECOND;
        assert!((5..45).contains(&second), "{second}");
        assert_eq!(offered, numbers(first..ALL));
        missing.set(first);
        // By then, the loop that creates the topics has noticed it too. Only its log line shows that.
        env.clock.sleep(SECOND * 10).await;
    };
    let lines = logged("reel_events=info", || with_kafka(crash));
    println!("{lines:#?}");
    let with = |text: &str| lines.iter().filter(|line| line.contains(text)).count();
    // The test does not wait for the first start, so that can look like an absence, too.
    let away = with("cannot be used");
    assert!((1..=2).contains(&away));
    assert_eq!(with("is back"), away);
    let back = lines.iter().rfind(|line| line.contains("is back")).unwrap();
    let (_, lost) = back.split_once("lost_events=").unwrap();
    let lost: u32 = lost.parse().unwrap();
    // Those that expire just when Kafka comes back are counted the next time.
    let latest = missing.get() - 3 * EACH_SECOND;
    assert!((latest..=missing.get()).contains(&lost), "{lost}");
}

#[test]
#[ignore = "needs Docker"]
fn a_frozen_kafka_holds_up_nobody_who_offers() {
    with_kafka(async |env, log, broker| {
        broker.start();
        until_ready(&env, &log).await;
        let next = end(&env, &log, TOPIC, FIRST).await;
        let mut offers = Offers::new(&env, &log);
        offers.send(0..1_000);
        offers.check("with Kafka");
        read(&log, TOPIC, FIRST, next, 1_000).await;
        broker.freeze();
        let mut offers = Offers::new(&env, &log);
        offers.send(1_000..2_000);
        offers.check("while it is frozen");
        let start = env.clock.instant();
        assert!(matches!(
            publish(&log, "lost").await,
            Err(StoreError::Unavailable(_))
        ));
        let took = env.clock.instant() - start;
        assert!(took < SECOND * 13, "{took:?}");
        broker.thaw();
        publish(&log, "stored").await.unwrap();
        let next = Offset::new(next.get() + 1_000);
        let last = end(&env, &log, TOPIC, FIRST).await;
        let count = usize::try_from(last.get() - next.get()).unwrap();
        let mut arrived = contents(&read(&log, TOPIC, FIRST, next, count).await[..count - 1]);
        // Kafka had received the other event before it could answer, so it may be there or not.
        arrived.retain(|event| event != "lost" && event != "stored");
        assert_eq!(arrived, numbers(1_000..2_000));
    });
}
