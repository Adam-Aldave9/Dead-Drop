use std::{convert::Infallible, error::Error, future, sync::Arc};

use tracing::{info, warn};
use video_env::Env;
use video_events::KafkaLog;
use video_types::EventLog;

/// The node's connection to Kafka, if it should have one.
pub struct Events(Option<Arc<KafkaLog>>);

impl Events {
    /// Does not wait for Kafka. Uploads and playback work without it, so nothing that goes wrong
    /// here stops the node.
    pub fn connect(env: &Env, brokers: Option<String>) -> Self {
        Self(
            brokers.and_then(|brokers| match KafkaLog::new(env.clone(), &brokers) {
                Ok(log) => {
                    info!(brokers, "sending events to Kafka");
                    Some(Arc::new(log))
                }
                Err(error) => {
                    let error = &error as &dyn Error;
                    warn!(error, brokers, "the node sends no events");
                    None
                }
            }),
        )
    }

    pub fn log(&self) -> Option<Arc<dyn EventLog>> {
        let log = self.0.clone()?;
        Some(log)
    }

    pub async fn work(&self) -> Infallible {
        match &self.0 {
            Some(log) => log.keep_topics().await,
            None => future::pending().await,
        }
    }

    pub async fn shutdown(self) {
        if let Some(log) = self.0 {
            log.close().await;
        }
    }
}
