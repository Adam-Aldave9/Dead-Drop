use std::{
    collections::BTreeMap,
    hash::{DefaultHasher, Hash, Hasher},
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use bytes::Bytes;
use tokio::sync::{
    Notify,
    futures::Notified,
    oneshot::{self, error::TryRecvError},
};
use video_env::Env;
use video_types::{EventLog, Offset, Partition, Record, Reply, Target, Timestamp, Topic};

use crate::{MOST_RECORDS, TIME_TO_ANSWER, TIME_TO_ARRIVE, error::LogError};

/// Stands in for Kafka in a simulation. All nodes share one, and it outlives them. It therefore has
/// no tasks of its own: whoever uses it also stores what has arrived in the meantime.
pub struct MemoryLog {
    env: Env,
    faults: Faults,
    state: Mutex<State>,
    changed: Notify,
}

/// What goes wrong between a node and the log. The chances are in percent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Faults {
    /// Each event takes up to this long. Two that are on their way together can change places.
    pub longest_delay: Duration,
    pub lost: u8,
    /// The log stores the event, but whoever published it does not hear of that.
    pub unanswered: u8,
    /// The log stores the event twice. Others can come in between.
    pub repeated: u8,
}

struct State {
    power: Power,
    partitions: BTreeMap<(Topic, Partition), Vec<Record>>,
    on_their_way: Vec<Sent>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Power {
    On,
    Off,
    /// On again, but nobody has used the log since. `start` cannot do that part itself, because the
    /// simulated clock only works inside a node.
    BackOn,
}

struct Sent {
    /// `None` if it gets lost.
    arrives: Option<Timestamp>,
    expires: Timestamp,
    to: (Topic, Partition),
    event: Bytes,
    /// Hears of it once the event is stored. If the event expires, this is dropped.
    stored: Option<oneshot::Sender<()>>,
}

impl MemoryLog {
    /// Nodes take their time from `env`, too, so it needs a simulated clock in a simulation.
    pub fn new(env: Env, faults: Faults) -> Self {
        let partitions = Topic::ALL.into_iter().flat_map(|topic| {
            let partitions = partitions(topic);
            partitions.map(move |partition| ((topic, partition), Vec::new()))
        });
        Self {
            env,
            faults,
            state: Mutex::new(State {
                power: Power::On,
                partitions: partitions.collect(),
                on_their_way: Vec::new(),
            }),
            changed: Notify::new(),
        }
    }

    /// Nobody reaches the log until it starts again. It keeps what it has stored.
    pub fn stop(&self) {
        self.lock().power = Power::Off;
        self.changed.notify_waiters();
    }

    pub fn start(&self) {
        let mut state = self.lock();
        if state.power == Power::Off {
            state.power = Power::BackOn;
        }
        self.changed.notify_waiters();
    }

    fn send(
        &self,
        topic: Topic,
        to: Target,
        event: &Bytes,
        limit: Duration,
        mut stored: Option<oneshot::Sender<()>>,
    ) -> Result<(), LogError> {
        let partition = match to {
            Target::Key(key) => partition_of(topic, &key),
            Target::Partition(partition) => partition,
        };
        let to = (topic, partition);
        if !self.lock().partitions.contains_key(&to) {
            return Err(LogError::NoSuchPartition(topic, partition));
        }
        let now = self.env.clock.now();
        let expires = now.saturating_add(limit);
        let lost = |stored| Sent {
            arrives: None,
            expires,
            to,
            event: event.clone(),
            stored,
        };
        let on_its_way = |stored| Sent {
            arrives: Some(now.saturating_add(self.delay())).filter(|arrives| *arrives <= expires),
            ..lost(stored)
        };
        let mut sent = Vec::new();
        if self.happens(self.faults.lost) {
            sent.push(lost(stored));
        } else {
            if self.happens(self.faults.unanswered) {
                sent.push(lost(stored.take()));
            }
            sent.push(on_its_way(stored));
            if self.happens(self.faults.repeated) {
                sent.push(on_its_way(None));
            }
        }
        self.lock().on_their_way.append(&mut sent);
        // Others may be waiting for something later than this.
        self.changed.notify_waiters();
        Ok(())
    }

    /// Stores what has arrived, and returns how long nothing else will change by itself.
    fn catch_up(&self) -> Option<Duration> {
        let now = self.env.clock.now();
        let mut state = self.lock();
        if state.catch_up(now) {
            self.changed.notify_waiters();
        }
        let next = state.next_change()?;
        Some(next.abs_diff(now))
    }

    async fn wait(&self, changed: Notified<'_>, limit: Option<Duration>) {
        match limit {
            None => changed.await,
            // Either way, the caller looks again.
            Some(limit) => drop(self.env.timeout(limit, changed).await),
        }
    }

    async fn until_stored(&self, mut stored: oneshot::Receiver<()>) -> Result<(), LogError> {
        loop {
            let changed = self.changed.notified();
            let limit = self.catch_up();
            match stored.try_recv() {
                Ok(()) => return Ok(()),
                Err(TryRecvError::Closed) => return Err(LogError::NoAnswer),
                Err(TryRecvError::Empty) => self.wait(changed, limit).await,
            }
        }
    }

    async fn until_on(&self) {
        loop {
            let changed = self.changed.notified();
            if self.lock().power != Power::Off {
                return;
            }
            changed.await;
        }
    }

    fn delay(&self) -> Duration {
        let share = u32::from_le_bytes(self.env.random_bytes());
        self.faults
            .longest_delay
            .mul_f64(f64::from(share) / f64::from(u32::MAX))
    }

    fn happens(&self, chance: u8) -> bool {
        u32::from_le_bytes(self.env.random_bytes()) % 100 < chance.into()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl EventLog for MemoryLog {
    fn offer(&self, topic: Topic, to: Target, event: Bytes) {
        // Nobody hears of an offered event that is lost.
        let _ = self.send(topic, to, &event, TIME_TO_ARRIVE, None);
        self.catch_up();
    }

    fn publish(&self, topic: Topic, to: Target, event: Bytes) -> Reply<'_, ()> {
        Box::pin(async move {
            let (sender, stored) = oneshot::channel();
            self.send(topic, to, &event, TIME_TO_ANSWER, Some(sender))?;
            Ok(self.until_stored(stored).await?)
        })
    }

    fn partitions(&self, topic: Topic) -> Reply<'_, Vec<Partition>> {
        Box::pin(async move {
            let on = self.env.timeout(TIME_TO_ANSWER, self.until_on()).await;
            on.map_err(|_| LogError::NoAnswer)?;
            Ok(partitions(topic).collect())
        })
    }

    fn read(&self, topic: Topic, partition: Partition, from: Offset) -> Reply<'_, Vec<Record>> {
        Box::pin(async move {
            loop {
                let changed = self.changed.notified();
                let limit = self.catch_up();
                let records = self.lock().records((topic, partition), from)?;
                if !records.is_empty() {
                    return Ok(records);
                }
                self.wait(changed, limit).await;
            }
        })
    }
}

impl State {
    /// Returns whether anything has arrived.
    fn catch_up(&mut self, now: Timestamp) -> bool {
        match self.power {
            Power::On => {}
            Power::Off => {
                self.drop_expired(now);
                return false;
            }
            Power::BackOn => {
                self.drop_expired(now);
                for sent in &mut self.on_their_way {
                    sent.arrives = sent.arrives.map(|arrives| arrives.max(now));
                }
                self.power = Power::On;
            }
        }
        let has_arrived = |sent: &mut Sent| sent.arrives.is_some_and(|arrives| arrives <= now);
        let mut arrived: Vec<_> = self.on_their_way.extract_if(.., has_arrived).collect();
        arrived.sort_by_key(|sent| sent.arrives);
        let has_news = !arrived.is_empty();
        for sent in arrived {
            self.store(sent, now);
        }
        // Only now, because nobody may have looked since the last of them arrived.
        self.drop_expired(now);
        has_news
    }

    fn store(&mut self, sent: Sent, now: Timestamp) {
        let Some(records) = self.partitions.get_mut(&sent.to) else {
            return;
        };
        let offset = records.last().map(|last| last.offset.next());
        records.push(Record {
            offset: offset.unwrap_or_default(),
            time: sent.arrives.unwrap_or(now),
            event: sent.event,
        });
        if let Some(stored) = sent.stored {
            // Whoever published it may be gone.
            let _ = stored.send(());
        }
    }

    fn drop_expired(&mut self, now: Timestamp) {
        self.on_their_way.retain(|sent| sent.expires > now);
    }

    fn next_change(&self) -> Option<Timestamp> {
        let changes = self.on_their_way.iter().map(|sent| match self.power {
            Power::Off => sent.expires,
            Power::On | Power::BackOn => sent.arrives.unwrap_or(sent.expires),
        });
        changes.min()
    }

    /// Empty if there are none yet, or if nobody reaches the log.
    fn records(&self, from: (Topic, Partition), first: Offset) -> Result<Vec<Record>, LogError> {
        let (topic, partition) = from;
        let stored = self.partitions.get(&from);
        let stored = stored.ok_or(LogError::NoSuchPartition(topic, partition))?;
        if self.power == Power::Off {
            return Ok(Vec::new());
        }
        let first = usize::try_from(first.get()).ok();
        let first = first.filter(|first| *first <= stored.len()).unwrap_or(0);
        let records = stored.iter().skip(first).take(MOST_RECORDS);
        Ok(records.cloned().collect())
    }
}

fn partitions(topic: Topic) -> impl Iterator<Item = Partition> {
    (0..topic.partition_count()).map(Partition::new)
}

fn partition_of(topic: Topic, key: &str) -> Partition {
    let mut hash = DefaultHasher::new();
    key.hash(&mut hash);
    Partition::new(hash.finish() % topic.partition_count())
}
