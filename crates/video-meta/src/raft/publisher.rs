use std::{error::Error, time::Duration};

use bytes::Bytes;
use tracing::{debug, error, info};
use video_env::TimedOut;
use video_types::{
    ClusterId, Command, CommandSet, Event, EventLog, EventNumber, InvalidEvent, Logged, RequestId,
    StoreError, Target, Timestamp, Topic, api::OutboxStatus,
};

#[cfg(feature = "sim")]
use super::Mistake;
use super::{RaftMetadata, RaftMetadataError};
use crate::state::{LogEvent, Outbox};

/// How often the leader looks for new events, and the least time between two marks.
const EVERY: Duration = Duration::from_secs(1);
/// Longer than the log itself takes to give up.
const TIME_TO_PUBLISH: Duration = Duration::from_secs(15);

#[derive(Debug, thiserror::Error)]
enum PublishError {
    /// The log may have stored the event all the same.
    #[error("the log did not confirm the event")]
    NotConfirmed(#[from] StoreError),
    #[error("the log did not answer in time")]
    NoAnswer(#[from] TimedOut),
    #[error("the group did not note what was published")]
    NotMarked(#[from] RaftMetadataError),
}

impl RaftMetadata {
    /// While this node leads, publishes the events in the outbox, one after another. If this is
    /// dropped or the lead is lost on the way, the next leader starts with the first event that is
    /// not marked, so some arrive twice.
    pub async fn publish_events(&self, log: &dyn EventLog) -> ! {
        let clock = &*self.env.clock;
        let mut last = EventNumber::default();
        loop {
            let start = clock.instant();
            let pause = match self.publish_waiting(log, &mut last).await {
                Ok(()) => EVERY.saturating_sub(clock.instant() - start),
                Err(error) => {
                    let error = &error as &dyn Error;
                    debug!(error, "cannot publish the next event yet");
                    EVERY
                }
            };
            clock.sleep(pause).await;
        }
    }

    /// `last` is the last event that this node knows to be published.
    async fn publish_waiting(
        &self,
        log: &dyn EventLog,
        last: &mut EventNumber,
    ) -> Result<(), PublishError> {
        if self.leading_term().is_err() || !self.all_know(CommandSet::PUBLISHED_EVENTS) {
            return Ok(());
        }
        let Some(cluster) = self.state.read(|state| state.outbox().cluster()) else {
            let cluster = ClusterId::from_bytes(self.env.random_bytes());
            self.mark(cluster, EventNumber::default()).await?;
            info!("from now on, changes to videos and nodes make events");
            return Ok(());
        };
        #[cfg(feature = "sim")]
        if self.state.disk.mistake == Some(Mistake::MarkTooEarly) {
            return self.mark_and_publish(cluster, log).await;
        }
        let published = self.publish_in_order(log, last).await;
        let oldest = self.state.read(|state| state.outbox().oldest());
        if oldest.is_some_and(|oldest| oldest.number <= *last) {
            self.mark(cluster, *last).await?;
        }
        published
    }

    /// Stops after a second, so that what is published is marked in between.
    async fn publish_in_order(
        &self,
        log: &dyn EventLog,
        last: &mut EventNumber,
    ) -> Result<(), PublishError> {
        let clock = &*self.env.clock;
        let start = clock.instant();
        while clock.instant() - start < EVERY
            && self.leading_term().is_ok()
            && let Some(event) = self.state.read(|state| state.outbox().after(*last))
        {
            self.publish(log, &event).await?;
            *last = event.number;
        }
        Ok(())
    }

    async fn publish(
        &self,
        log: &dyn EventLog,
        event: &Logged<LogEvent>,
    ) -> Result<(), PublishError> {
        match encode(event) {
            Ok((topic, to, bytes)) => {
                let published = log.publish(topic, to, bytes);
                self.env.timeout(TIME_TO_PUBLISH, published).await??;
            }
            // It would hold up all later events forever.
            Err(error) => {
                let error = &error as &dyn Error;
                error!(error, ?event, "skipped an event that cannot be written");
            }
        }
        Ok(())
    }

    async fn mark(
        &self,
        cluster: ClusterId,
        through: EventNumber,
    ) -> Result<(), RaftMetadataError> {
        let request_id = RequestId::from_bytes(self.env.random_bytes());
        let mark = |_| Command::MarkPublished { cluster, through };
        self.write(request_id, mark).await?;
        Ok(())
    }

    #[cfg(feature = "sim")]
    async fn mark_and_publish(
        &self,
        cluster: ClusterId,
        log: &dyn EventLog,
    ) -> Result<(), PublishError> {
        let events: Vec<_> = self.state.read(|state| state.outbox().events().collect());
        if let Some(newest) = events.last() {
            self.mark(cluster, newest.number).await?;
        }
        for event in &events {
            self.publish(log, event).await?;
        }
        Ok(())
    }
}

/// `None` while the outbox is off.
pub(super) fn status(outbox: &Outbox, now: Timestamp) -> Option<OutboxStatus> {
    outbox.cluster()?;
    let age = |event: Logged<_>| u64::try_from(now.millis_after(event.at)).unwrap_or(0);
    Some(OutboxStatus {
        waiting: outbox.waiting() as u64,
        oldest_millis_ago: outbox.oldest().map(age),
        dropped: outbox.dropped(),
    })
}

fn encode(event: &Logged<LogEvent>) -> Result<(Topic, Target, Bytes), InvalidEvent> {
    match event.change {
        LogEvent::Video(change) => encode_as(event, change),
        LogEvent::Cluster(change) => encode_as(event, change),
    }
}

fn encode_as<E>(event: &Logged<LogEvent>, change: E) -> Result<(Topic, Target, Bytes), InvalidEvent>
where
    Logged<E>: Event,
{
    let event = Logged {
        cluster: event.cluster,
        number: event.number,
        at: event.at,
        change,
    };
    Ok((Logged::<E>::TOPIC, event.target(), event.to_bytes()?))
}
