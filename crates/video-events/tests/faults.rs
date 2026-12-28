//! What can go wrong in a simulation.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use turmoil::Sim;
use video_env::{Env, sim::SimDisk};
use video_events::{Faults, MemoryLog};
use video_types::{EventLog, Offset, Partition, Record, StoreError, Target, Topic};

const TOPIC: Topic = Topic::ClusterEvents;
const PARTITION: Partition = Partition::new(0);
const TO: Target = Target::Partition(PARTITION);
const START: Offset = Offset::new(0);
const SECOND: Duration = Duration::from_secs(1);
const NEVER: Faults = Faults {
    longest_delay: Duration::ZERO,
    lost: 0,
    unanswered: 0,
    repeated: 0,
};

fn simulation(seed: u64, faults: Faults) -> (Sim<'static>, Env, Arc<MemoryLog>) {
    let sim = video_sim::builder(seed)
        .simulation_duration(SECOND * 600)
        .build();
    let env = Env::simulated(seed, SimDisk::new());
    let log = Arc::new(MemoryLog::new(env.clone(), faults));
    (sim, env, log)
}

fn with<F: Future<Output = ()> + 'static>(
    faults: Faults,
    test: impl FnOnce(Env, Arc<MemoryLog>) -> F,
) {
    let (mut sim, env, log) = simulation(1, faults);
    let test = test(env, log);
    sim.client("node", async move {
        test.await;
        Ok(())
    });
    sim.run().unwrap();
}

/// What the log has stored so far. Waits for a moment if that is nothing.
async fn stored(env: &Env, log: &MemoryLog) -> Vec<Record> {
    let read = log.read(TOPIC, PARTITION, START);
    env.timeout(SECOND, read)
        .await
        .map_or_else(|_| Vec::new(), Result::unwrap)
}

fn texts(records: &[Record]) -> Vec<String> {
    let text = |record: &Record| String::from_utf8(record.event.to_vec()).unwrap();
    records.iter().map(text).collect()
}

fn numbers(range: std::ops::Range<u32>) -> Vec<String> {
    range.map(|n| n.to_string()).collect()
}

#[test]
fn events_can_take_a_while_and_change_places() {
    let faults = Faults {
        longest_delay: SECOND * 5,
        ..NEVER
    };
    with(faults, async |env, log| {
        let sent = numbers(0..100);
        for event in &sent {
            log.offer(TOPIC, TO, event.clone().into());
        }
        env.clock.sleep(SECOND).await;
        let first = stored(&env, &log).await.len();
        assert!((1..100).contains(&first), "{first}");
        // Longer than an event may take. Nobody looks at the log in the meantime.
        env.clock.sleep(SECOND * 120).await;
        let records = stored(&env, &log).await;
        assert!(records.is_sorted_by_key(|record| record.time));
        let mut arrived = texts(&records);
        assert_ne!(arrived, sent);
        arrived.sort_by_key(|event| event.parse::<u32>().unwrap());
        assert_eq!(arrived, sent);
    });
}

#[test]
fn a_lost_event_never_arrives_and_whoever_published_it_hears_so() {
    with(Faults { lost: 100, ..NEVER }, async |env, log| {
        log.offer(TOPIC, TO, "offered".into());
        let start = env.clock.instant();
        let published = log.publish(TOPIC, TO, "published".into()).await;
        assert!(matches!(published, Err(StoreError::Unavailable(_))));
        assert!(env.clock.instant() - start >= SECOND * 10);
        assert_eq!(stored(&env, &log).await, []);
    });
}

#[test]
fn an_event_can_be_stored_although_the_answer_is_lost() {
    let faults = Faults {
        unanswered: 100,
        ..NEVER
    };
    with(faults, async |env, log| {
        let published = log.publish(TOPIC, TO, "published".into()).await;
        assert!(matches!(published, Err(StoreError::Unavailable(_))));
        assert_eq!(texts(&stored(&env, &log).await), ["published"]);
    });
}

#[test]
fn a_repeated_event_has_two_offsets() {
    let faults = Faults {
        repeated: 100,
        ..NEVER
    };
    with(faults, async |env, log| {
        for event in ["one", "two"] {
            log.publish(TOPIC, TO, event.into()).await.unwrap();
        }
        let records = stored(&env, &log).await;
        assert_eq!(texts(&records), ["one", "one", "two", "two"]);
        let offsets = records.iter().map(|record| record.offset.get());
        assert_eq!(offsets.collect::<Vec<_>>(), [0, 1, 2, 3]);
    });
}

#[test]
fn nobody_reaches_a_log_that_has_stopped() {
    with(NEVER, async |env, log| {
        log.publish(TOPIC, TO, "before".into()).await.unwrap();
        log.stop();
        let start = env.clock.instant();
        log.offer(TOPIC, TO, "offered".into());
        assert_eq!(env.clock.instant(), start);
        assert_eq!(stored(&env, &log).await, []);
        let (published, partitions) = tokio::join!(
            log.publish(TOPIC, TO, "published".into()),
            log.partitions(TOPIC)
        );
        assert!(matches!(published, Err(StoreError::Unavailable(_))));
        assert!(matches!(partitions, Err(StoreError::Unavailable(_))));

        log.start();
        // The other one was given up after 10 seconds.
        assert_eq!(texts(&stored(&env, &log).await), ["before", "offered"]);
        log.partitions(TOPIC).await.unwrap();
    });
}

#[test]
fn whoever_waits_goes_on_once_the_log_is_back() {
    with(NEVER, async |env, log| {
        log.stop();
        let back = async {
            env.clock.sleep(SECOND * 5).await;
            log.start();
        };
        let (published, partitions, records, ()) = tokio::join!(
            log.publish(TOPIC, TO, "published".into()),
            log.partitions(TOPIC),
            log.read(TOPIC, PARTITION, START),
            back
        );
        published.unwrap();
        assert_eq!(partitions.unwrap(), [PARTITION]);
        assert_eq!(texts(&records.unwrap()), ["published"]);
    });
}

#[test]
fn the_oldest_offered_events_are_lost_if_the_log_stays_away() {
    with(NEVER, async |env, log| {
        log.stop();
        for event in numbers(0..10) {
            log.offer(TOPIC, TO, event.into());
            env.clock.sleep(SECOND * 10).await;
        }
        log.start();
        let back = env.clock.now();
        let records = stored(&env, &log).await;
        // The oldest of them was sent 50 seconds ago, and the one before it a minute ago.
        assert_eq!(texts(&records), numbers(5..10));
        assert!(records.iter().all(|record| record.time == back));
    });
}

#[test]
fn the_log_outlives_the_nodes() {
    let faults = Faults {
        longest_delay: SECOND * 5,
        ..NEVER
    };
    let (mut sim, env, log) = simulation(1, faults);
    let publisher = Arc::clone(&log);
    sim.host("publisher", move || {
        let log = Arc::clone(&publisher);
        async move {
            for event in numbers(0..20) {
                log.offer(TOPIC, TO, event.into());
            }
            log.publish(TOPIC, TO, "20".into()).await.unwrap();
            panic!("the event was meant to be on its way for longer");
        }
    });
    sim.client("reader", async move {
        env.clock.sleep(SECOND * 10).await;
        let mut arrived = texts(&stored(&env, &log).await);
        arrived.sort_by_key(|event| event.parse::<u32>().unwrap());
        assert_eq!(arrived, numbers(0..21));
        Ok(())
    });
    sim.step().unwrap();
    sim.crash("publisher");
    sim.run().unwrap();
}

#[test]
fn a_seed_always_leads_to_the_same_events() {
    let run = |seed| {
        let faults = Faults {
            longest_delay: SECOND * 5,
            lost: 20,
            unanswered: 20,
            repeated: 20,
        };
        let (mut sim, env, log) = simulation(seed, faults);
        let seen = Arc::new(Mutex::new(Vec::new()));
        for node in 0..3 {
            let (env, log, seen) = (env.clone(), Arc::clone(&log), Arc::clone(&seen));
            sim.client(format!("node-{node}"), async move {
                for n in 0..20 {
                    let event = Bytes::from(format!("{node} {n}"));
                    if n % 2 == 0 {
                        log.offer(TOPIC, TO, event);
                    } else {
                        let stored = log.publish(TOPIC, TO, event).await.is_ok();
                        seen.lock().unwrap().push(format!("{node} {n} {stored}"));
                    }
                }
                env.clock.sleep(SECOND * 60).await;
                let records = stored(&env, &log).await;
                let records = records.iter().map(|record| format!("{record:?}"));
                seen.lock().unwrap().extend(records);
                Ok(())
            });
        }
        sim.run().unwrap();
        seen.lock().unwrap().clone()
    };
    let first = run(1);
    assert!(first.iter().any(|line| line.ends_with("true")));
    assert!(first.iter().any(|line| line.ends_with("false")));
    assert_eq!(first, run(1));
    assert_ne!(first, run(2));
}
