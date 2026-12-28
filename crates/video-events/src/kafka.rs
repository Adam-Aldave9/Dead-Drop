use std::{
    convert::Infallible,
    ops::Deref,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::FutureExt;
use rdkafka::{
    ClientConfig, ClientContext, Message, TopicPartitionList,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    config::RDKafkaLogLevel,
    consumer::{Consumer, ConsumerContext, StreamConsumer},
    error::{KafkaError, RDKafkaErrorCode},
    message::BorrowedMessage,
    producer::{
        BaseRecord, DeliveryResult, FutureProducer, FutureRecord, Producer, ProducerContext,
        ThreadedProducer,
    },
};
use tokio::sync::Notify;
use video_env::Env;
use video_types::{EventLog, Offset, Partition, Record, Reply, Target, Timestamp, Topic};

use crate::{
    MOST_RECORDS, TIME_TO_ANSWER, TIME_TO_ARRIVE,
    error::{LogError, NoClient},
};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);
/// A thousand viewers watch for about 8 hours until they have filled a partition.
const PARTITION_SIZE: &str = "268435456";
/// Kafka only deletes whole files, so they have to be smaller than a partition.
const FILE_SIZE: &str = "67108864";
/// The copies of each partition are a setting of the broker. Three brokers can keep three.
const BROKERS_CHOICE: i32 = -1;
const MOST_OFFERED: &str = "100000";
/// Readers that wait for somebody to continue where they have stopped.
const MOST_IDLE: usize = 16;
/// The question for the partitions blocks a thread, and a node that stops has to wait for it.
const ATTEMPTS: u32 = 5;
/// How many a reader skips before it pauses.
const MOST_ERRORS: usize = 1_000;
/// Somebody could have deleted the topics, or Kafka's disk.
const LOOK_AT_TOPICS: Duration = Duration::from_secs(60);
const TRY_AGAIN: Duration = Duration::from_secs(1);

/// Works without Kafka, too, for as long as it is away.
pub struct KafkaLog {
    env: Env,
    config: ClientConfig,
    news: News,
    offered: ThreadedProducer<News>,
    published: FutureProducer<News>,
    admin: AdminClient<News>,
    idle: Mutex<Vec<Reader>>,
}

struct Reader {
    consumer: StreamConsumer<News>,
    place: (Topic, Partition),
    next: Offset,
}

/// Gives the reader back, even if the caller stops waiting. It has lost nothing then.
struct Borrowed<'a> {
    log: &'a KafkaLog,
    reader: Option<Reader>,
}

impl KafkaLog {
    /// `brokers` is a list of hosts and ports, with commas between them. Has to run inside of
    /// tokio, but does not wait for Kafka.
    pub fn new(env: Env, brokers: &str) -> Result<Self, NoClient> {
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", brokers)
            .set("client.id", "video-store")
            // By default, it could wait for 10 seconds after Kafka is back.
            .set("reconnect.backoff.max.ms", "1000")
            .set_log_level(RDKafkaLogLevel::Warning);
        let producer = |time_to_arrive: Duration| {
            let mut config = config.clone();
            config.set("message.timeout.ms", time_to_arrive.as_millis().to_string());
            config
        };
        let news = News::default();
        Ok(Self {
            env,
            offered: producer(TIME_TO_ARRIVE)
                .set("queue.buffering.max.messages", MOST_OFFERED)
                .create_with_context(news.clone())?,
            published: producer(TIME_TO_ANSWER)
                .set("linger.ms", "0")
                .create_with_context(news.clone())?,
            admin: config.create_with_context(news.clone())?,
            idle: Mutex::default(),
            config,
            news,
        })
    }

    /// Creates the topics that are missing, as soon as Kafka can be reached and whenever they are
    /// lost. It also logs when Kafka goes away and when it is back. It never ends, so run it for as
    /// long as the log is in use.
    pub async fn keep_topics(&self) -> Infallible {
        let mut works = true;
        loop {
            match self.create_topics().await {
                Ok(()) => {
                    if !works {
                        let lost = self.news.lost.swap(0, Ordering::Relaxed);
                        tracing::info!(lost_events = lost, "Kafka is back");
                    }
                    works = true;
                    let doubt = self.news.doubt.notified();
                    let _ = self.env.timeout(LOOK_AT_TOPICS, doubt).await;
                }
                Err(error) => {
                    if works {
                        let reason = self.news.reason();
                        tracing::warn!(%error, reason, "Kafka cannot be used right now");
                    }
                    works = false;
                    self.env.clock.sleep(TRY_AGAIN).await;
                }
            }
        }
    }

    /// Whoever drops the log waits for the threads of its client, which takes up to a second. This
    /// waits where it holds up nobody else, if no one else has the log any more. Events that were
    /// only offered so far are lost.
    pub async fn close(self: Arc<Self>) {
        let env = self.env.clone();
        // It only fails if the runtime ends first.
        let _ = env.blocking(move || drop(self)).await;
    }

    async fn create_topics(&self) -> Result<(), KafkaError> {
        let kept_for = Topic::ALL.map(|topic| kept_for(topic).as_millis().to_string());
        let mut topics = Vec::new();
        for (topic, kept_for) in Topic::ALL.into_iter().zip(&kept_for) {
            let count = i32::try_from(topic.partition_count()).unwrap_or(i32::MAX);
            let new = NewTopic::new(topic.name(), count, TopicReplication::Fixed(BROKERS_CHOICE))
                .set("message.timestamp.type", "LogAppendTime")
                .set("retention.ms", kept_for)
                .set("retention.bytes", PARTITION_SIZE)
                .set("segment.bytes", FILE_SIZE);
            topics.push(new);
        }
        let options = AdminOptions::new()
            .request_timeout(Some(TIME_TO_ANSWER))
            .operation_timeout(Some(TIME_TO_ANSWER));
        for created in self.admin.create_topics(&topics, &options).await? {
            match created {
                Ok(topic) => tracing::info!(topic, "created a topic"),
                Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                Err((_, error)) => return Err(KafkaError::AdminOp(error)),
            }
        }
        Ok(())
    }

    async fn ask_for_partitions(&self, topic: Topic) -> Result<Vec<Partition>, LogError> {
        let mut attempts = 1;
        let answer = loop {
            let producer = self.published.clone();
            let ask = move || {
                let client = producer.client();
                client.fetch_metadata(Some(topic.name()), TIME_TO_ANSWER / ATTEMPTS)
            };
            match self.env.blocking(ask).await? {
                Ok(answer) => break answer,
                Err(error) if attempts == ATTEMPTS => return Err(error.into()),
                Err(_) => attempts += 1,
            }
        };
        let mut partitions = Vec::new();
        for topic in answer.topics() {
            if let Some(error) = topic.error() {
                return Err(KafkaError::MetadataFetch(error.into()).into());
            }
            let numbers = topic.partitions().iter().map(|partition| partition.id());
            partitions.extend(numbers.filter_map(|number| u64::try_from(number).ok()));
        }
        partitions.sort_unstable();
        Ok(partitions.into_iter().map(Partition::new).collect())
    }

    async fn publish_one(&self, topic: Topic, to: &Target, event: &Bytes) -> Result<(), LogError> {
        let mut record = FutureRecord::<str, [u8]>::to(topic.name()).payload(event);
        (record.key, record.partition) = place(topic, to)?;
        match self.published.send(record, Duration::ZERO).await {
            Ok(_) => Ok(()),
            Err((error, _)) => Err(match (error.rdkafka_error_code(), to) {
                (Some(RDKafkaErrorCode::UnknownPartition), Target::Partition(partition)) => {
                    LogError::NoSuchPartition(topic, *partition)
                }
                _ => error.into(),
            }),
        }
    }

    async fn read_some(
        &self,
        place: (Topic, Partition),
        from: Offset,
    ) -> Result<Vec<Record>, LogError> {
        let (topic, partition) = place;
        loop {
            let mut reader = self.borrow(place, from)?;
            let error = match reader.read().await {
                Ok(records) => return Ok(records),
                Err(error) => error,
            };
            tracing::debug!(%topic, %partition, %error, "cannot read events right now");
            if is_missing(&error) {
                // The next one looks for it anew.
                self.retire(reader.reader.take());
                if let Ok(partitions) = self.ask_for_partitions(topic).await
                    && !partitions.contains(&partition)
                {
                    return Err(LogError::NoSuchPartition(topic, partition));
                }
            }
            self.env.clock.sleep(TRY_AGAIN).await;
        }
    }

    fn borrow(&self, place: (Topic, Partition), from: Offset) -> Result<Borrowed<'_>, LogError> {
        let mut idle = self.idle();
        let continues = |reader: &Reader| reader.place == place && reader.next == from;
        let found = idle.iter().position(continues);
        let found = found.map(|found| idle.remove(found));
        drop(idle);
        let reader = match found {
            Some(reader) => reader,
            None => Reader::new(&self.config, &self.news, place, from)?,
        };
        Ok(Borrowed {
            log: self,
            reader: Some(reader),
        })
    }

    /// Closing the connections of a reader takes a moment.
    fn retire(&self, reader: Option<Reader>) {
        if let Some(reader) = reader {
            self.env.start_blocking(move || drop(reader));
        }
    }

    fn idle(&self) -> MutexGuard<'_, Vec<Reader>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl EventLog for KafkaLog {
    fn offer(&self, topic: Topic, to: Target, event: Bytes) {
        let mut record = BaseRecord::<str, [u8]>::to(topic.name()).payload(&event);
        let sent = place(topic, &to).and_then(|place| {
            (record.key, record.partition) = place;
            self.offered.send(record).map_err(|(error, _)| error.into())
        });
        if sent.is_err() {
            self.news.count_lost();
        }
    }

    fn publish(&self, topic: Topic, to: Target, event: Bytes) -> Reply<'_, ()> {
        Box::pin(async move { Ok(self.publish_one(topic, &to, &event).await?) })
    }

    fn partitions(&self, topic: Topic) -> Reply<'_, Vec<Partition>> {
        Box::pin(async move { Ok(self.ask_for_partitions(topic).await?) })
    }

    fn read(&self, topic: Topic, partition: Partition, from: Offset) -> Reply<'_, Vec<Record>> {
        Box::pin(async move { Ok(self.read_some((topic, partition), from).await?) })
    }
}

impl Reader {
    fn new(
        config: &ClientConfig,
        news: &News,
        place: (Topic, Partition),
        from: Offset,
    ) -> Result<Self, LogError> {
        let (topic, partition) = place;
        let consumer: StreamConsumer<News> = config
            .clone()
            // The client insists on a name, although no reader joins a group.
            .set("group.id", "video-store")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            // If Kafka does not have the offset.
            .set("auto.offset.reset", "earliest")
            // By default, it would keep up to 64 MB ready for each partition.
            .set("queued.max.messages.kbytes", "1024")
            // When that is full, it would pause for a second. A reader empties it in milliseconds.
            .set("fetch.queue.backoff.ms", "20")
            .create_with_context(news.clone())?;
        let mut assignment = TopicPartitionList::new();
        let offset = i64::try_from(from.get()).unwrap_or(i64::MAX);
        assignment.add_partition_offset(
            topic.name(),
            number(topic, partition)?,
            rdkafka::Offset::Offset(offset),
        )?;
        consumer.assign(&assignment)?;
        Ok(Self {
            consumer,
            place,
            next: from,
        })
    }

    /// Waits for one event and takes those that have arrived with it. It only waits before it has
    /// taken any, so a caller that stops waiting loses none.
    async fn read(&mut self) -> Result<Vec<Record>, KafkaError> {
        let mut first = self.consumer.recv().await;
        // While Kafka is away, errors pile up in front of the next event.
        for _ in 0..MOST_ERRORS {
            if first.as_ref().map_or_else(is_missing, |_| true) {
                break;
            }
            match self.consumer.recv().now_or_never() {
                Some(next) => first = next,
                None => break,
            }
        }
        let mut records = vec![record(&first?)];
        while records.len() < MOST_RECORDS
            && let Some(Ok(message)) = self.consumer.recv().now_or_never()
        {
            records.push(record(&message));
        }
        if let Some(last) = records.last() {
            self.next = last.offset.next();
        }
        Ok(records)
    }
}

impl Borrowed<'_> {
    async fn read(&mut self) -> Result<Vec<Record>, KafkaError> {
        match &mut self.reader {
            Some(reader) => reader.read().await,
            None => Ok(Vec::new()),
        }
    }
}

impl Drop for Borrowed<'_> {
    fn drop(&mut self) {
        let Some(reader) = self.reader.take() else {
            return;
        };
        let mut idle = self.log.idle();
        idle.push(reader);
        let oldest = (idle.len() > MOST_IDLE).then(|| idle.remove(0));
        drop(idle);
        self.log.retire(oldest);
    }
}

/// What Kafka's client tells by itself. It repeats itself for as long as Kafka is away, so only
/// `keep_topics` logs that.
#[derive(Clone, Default)]
struct News(Arc<Told>);

#[derive(Default)]
struct Told {
    /// Kafka may have gone away.
    doubt: Notify,
    /// Offered events, since Kafka was last back.
    lost: AtomicU64,
    /// The last thing that went wrong, such as a name that nobody knows.
    reason: Mutex<String>,
}

impl Deref for News {
    type Target = Told;

    fn deref(&self) -> &Told {
        &self.0
    }
}

impl Told {
    fn count_lost(&self) {
        self.lost.fetch_add(1, Ordering::Relaxed);
    }

    fn reason(&self) -> String {
        let reason = self.reason.lock().unwrap_or_else(PoisonError::into_inner);
        reason.clone()
    }
}

impl ClientContext for News {
    fn log(&self, _: RDKafkaLogLevel, _: &str, message: &str) {
        tracing::debug!(message, "Kafka's client");
    }

    fn error(&self, error: KafkaError, reason: &str) {
        tracing::debug!(%error, reason, "Kafka's client");
        let mut last = self.reason.lock().unwrap_or_else(PoisonError::into_inner);
        reason.clone_into(&mut last);
        drop(last);
        self.doubt.notify_one();
    }
}

impl ConsumerContext for News {}

impl ProducerContext for News {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, (): ()) {
        if result.is_err() {
            self.count_lost();
        }
    }
}

fn kept_for(topic: Topic) -> Duration {
    match topic {
        Topic::PlaybackEvents => DAY * 7,
        Topic::VideoLifecycle | Topic::ClusterEvents => DAY * 30,
    }
}

fn is_missing(error: &KafkaError) -> bool {
    matches!(
        error.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::UnknownPartition
                | RDKafkaErrorCode::UnknownTopic
                | RDKafkaErrorCode::UnknownTopicOrPartition
        )
    )
}

/// The key and the partition, of which Kafka wants only one.
fn place(topic: Topic, to: &Target) -> Result<(Option<&str>, Option<i32>), LogError> {
    Ok(match to {
        Target::Key(key) => (Some(key), None),
        Target::Partition(partition) => (None, Some(number(topic, *partition)?)),
    })
}

fn number(topic: Topic, partition: Partition) -> Result<i32, LogError> {
    i32::try_from(partition.get()).map_err(|_| LogError::NoSuchPartition(topic, partition))
}

fn record(message: &BorrowedMessage<'_>) -> Record {
    let time = message.timestamp().to_millis().unwrap_or_default();
    Record {
        offset: Offset::new(u64::try_from(message.offset()).unwrap_or_default()),
        time: Timestamp::from_millis(u64::try_from(time).unwrap_or_default()),
        event: Bytes::copy_from_slice(message.payload().unwrap_or_default()),
    }
}
