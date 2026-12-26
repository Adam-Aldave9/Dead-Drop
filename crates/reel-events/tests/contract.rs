//! What every event log promises.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use bytes::Bytes;
use reel_env::{Env, sim::SimDisk};
use reel_events::{Faults, MemoryLog};
use reel_types::{EventLog, Offset, Partition, Record, StoreError, Target, Topic};

type Log = Arc<dyn EventLog>;

const FIRST: Partition = Partition::new(0);
const A_MOMENT: Duration = Duration::from_secs(1);

fn on_every_log<F: Future<Output = ()> + 'static>(contract: fn(Env, Log) -> F) {
    let slow = Faults {
        longest_delay: Duration::from_millis(200),
        ..Faults::default()
    };
    for faults in [Faults::default(), slow] {
        let mut sim = reel_sim::builder(1)
            .simulation_duration(Duration::from_secs(600))
            .build();
        let env = Env::simulated(1, SimDisk::new());
        sim.client("node", async move {
            let log = Arc::new(MemoryLog::new(env.clone(), faults));
            contract(env, log).await;
            Ok(())
        });
        sim.run().unwrap();
    }
}

/// The place after the last event. Other tests may have used the same log before.
async fn end(env: &Env, log: &Log, topic: Topic, partition: Partition) -> Offset {
    let last = Bytes::from(env.random_bytes::<16>().to_vec());
    let to = Target::Partition(partition);
    log.publish(topic, to, last.clone()).await.unwrap();
    let mut next = Offset::default();
    loop {
        for record in log.read(topic, partition, next).await.unwrap() {
            next = record.offset.next();
            if record.event == last {
                return next;
            }
        }
    }
}

async fn read(
    log: &Log,
    topic: Topic,
    partition: Partition,
    mut from: Offset,
    count: usize,
) -> Vec<Record> {
    let mut records = Vec::new();
    while records.len() < count {
        let more = log.read(topic, partition, from).await.unwrap();
        from = more.last().unwrap().offset.next();
        records.extend(more);
    }
    assert_eq!(records.len(), count);
    records
}

fn events(count: usize) -> Vec<Bytes> {
    (0..count).map(|n| format!("event {n}").into()).collect()
}

fn contents(records: &[Record]) -> Vec<Bytes> {
    records.iter().map(|record| record.event.clone()).collect()
}

#[test]
fn every_topic_has_its_partitions() {
    on_every_log(|_, log| async move {
        for topic in Topic::ALL {
            let partitions = log.partitions(topic).await.unwrap();
            let expected = (0..topic.partition_count()).map(Partition::new);
            assert_eq!(partitions, expected.collect::<Vec<_>>());
        }
    });
}

#[test]
fn events_that_are_published_one_after_another_stay_in_order() {
    on_every_log(|env, log| async move {
        let topic = Topic::ClusterEvents;
        let start = end(&env, &log, topic, FIRST).await;
        let sent = events(5);
        for (n, event) in sent.iter().enumerate() {
            let to = Target::Key(n.to_string());
            log.publish(topic, to, event.clone()).await.unwrap();
        }
        let records = read(&log, topic, FIRST, start, 5).await;
        assert_eq!(contents(&records), sent);
        let mut expected = start;
        for record in &records {
            assert_eq!(record.offset, expected);
            expected = expected.next();
            // Kafka has a clock of its own.
            assert!(record.time.abs_diff(env.clock.now()) < Duration::from_secs(60));
        }
        let middle = records[2].offset;
        assert_eq!(read(&log, topic, FIRST, middle, 3).await, records[2..]);
    });
}

#[test]
fn a_key_always_leads_to_the_same_partition() {
    on_every_log(|env, log| async move {
        let topic = Topic::PlaybackEvents;
        let partitions = log.partitions(topic).await.unwrap();
        let mut starts = Vec::new();
        for partition in &partitions {
            starts.push(end(&env, &log, topic, *partition).await);
        }
        for round in 0..2 {
            for key in 0..20 {
                let event = format!("{key} {round}").into();
                let to = Target::Key(key.to_string());
                log.publish(topic, to, event).await.unwrap();
            }
        }
        let mut found = BTreeMap::<String, Vec<(Partition, String)>>::new();
        let mut used = 0;
        for (partition, start) in partitions.into_iter().zip(starts) {
            let last = end(&env, &log, topic, partition).await;
            let count = usize::try_from(last.get() - start.get()).unwrap() - 1;
            used += usize::from(count > 0);
            let records = read(&log, topic, partition, start, count + 1).await;
            for record in &records[..count] {
                let text = String::from_utf8(record.event.to_vec()).unwrap();
                let (key, round) = text.split_once(' ').unwrap();
                let rounds = found.entry(key.to_owned()).or_default();
                rounds.push((partition, round.to_owned()));
            }
        }
        assert!(used > 1);
        assert_eq!(found.len(), 20);
        for (key, rounds) in found {
            let [(one, first), (other, second)] = rounds.as_slice() else {
                panic!("{key}: {rounds:?}");
            };
            assert_eq!(one, other);
            assert_eq!((first.as_str(), second.as_str()), ("0", "1"));
        }
    });
}

#[test]
fn an_event_can_go_to_a_chosen_partition() {
    on_every_log(|env, log| async move {
        let topic = Topic::PlaybackEvents;
        let partitions = log.partitions(topic).await.unwrap();
        let mut starts = Vec::new();
        for partition in &partitions {
            starts.push(end(&env, &log, topic, *partition).await);
        }
        for partition in &partitions {
            let to = Target::Partition(*partition);
            let event = partition.to_string().into();
            log.publish(topic, to, event).await.unwrap();
        }
        for (partition, start) in partitions.into_iter().zip(starts) {
            let records = read(&log, topic, partition, start, 1).await;
            assert_eq!(contents(&records), [partition.to_string()]);
        }
    });
}

/// There are more of them than one read returns.
#[test]
fn offered_events_arrive() {
    on_every_log(|env, log| async move {
        let topic = Topic::PlaybackEvents;
        let start = end(&env, &log, topic, FIRST).await;
        let mut sent = events(2_500);
        for event in &sent {
            log.offer(topic, Target::Partition(FIRST), event.clone());
        }
        let mut arrived = contents(&read(&log, topic, FIRST, start, sent.len()).await);
        sent.sort();
        arrived.sort();
        assert_eq!(arrived, sent);
        let one_read = log.read(topic, FIRST, start).await.unwrap();
        assert!(one_read.len() < sent.len());
    });
}

#[test]
fn a_reader_waits_for_the_next_event() {
    on_every_log(|env, log| async move {
        let topic = Topic::VideoLifecycle;
        let start = end(&env, &log, topic, FIRST).await;
        let too_early = env.timeout(A_MOMENT, log.read(topic, FIRST, start)).await;
        assert!(too_early.is_err());

        let offer = async {
            env.clock.sleep(A_MOMENT).await;
            log.offer(topic, Target::Partition(FIRST), "late".into());
        };
        let (one, other, ()) = tokio::join!(
            log.read(topic, FIRST, start),
            log.read(topic, FIRST, start),
            offer
        );
        let (one, other) = (one.unwrap(), other.unwrap());
        assert_eq!(contents(&one), ["late"]);
        assert_eq!(one, other);
    });
}

/// It may have lost its disk since somebody noted that offset.
#[test]
fn a_reader_with_an_unknown_offset_starts_with_the_oldest_event() {
    on_every_log(|env, log| async move {
        let topic = Topic::VideoLifecycle;
        end(&env, &log, topic, FIRST).await;
        let oldest = log.read(topic, FIRST, Offset::default()).await.unwrap();
        let far = Offset::new(1_000_000);
        let records = log.read(topic, FIRST, far).await.unwrap();
        assert_eq!(records[0], oldest[0]);
    });
}

#[test]
fn a_partition_that_does_not_exist_is_an_error() {
    on_every_log(|_, log| async move {
        let topic = Topic::ClusterEvents;
        let wrong = Partition::new(1);
        let to = Target::Partition(wrong);
        let published = log.publish(topic, to.clone(), "lost".into()).await;
        assert!(matches!(published, Err(StoreError::Failed(_))));
        let read = log.read(topic, wrong, Offset::default()).await;
        assert!(matches!(read, Err(StoreError::Failed(_))));
        log.offer(topic, to, "lost".into());
    });
}
