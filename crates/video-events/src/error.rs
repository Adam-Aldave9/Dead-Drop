use rdkafka::error::KafkaError;
use video_env::JobLost;
use video_types::{Partition, StoreError, Topic};

#[derive(Debug, thiserror::Error)]
#[error("Kafka's client does not start")]
pub struct NoClient(#[from] KafkaError);

#[derive(Debug, thiserror::Error)]
pub(crate) enum LogError {
    #[cfg(feature = "sim")]
    #[error("the event log did not answer in time")]
    NoAnswer,
    #[error("{0} has no partition {1}")]
    NoSuchPartition(Topic, Partition),
    #[error("Kafka did not do it")]
    Kafka(#[from] KafkaError),
    #[error("the request to Kafka was dropped")]
    Dropped(#[from] JobLost),
}

impl From<LogError> for StoreError {
    fn from(error: LogError) -> Self {
        match error {
            #[cfg(feature = "sim")]
            LogError::NoAnswer => Self::Unavailable(error.into()),
            LogError::Kafka(_) | LogError::Dropped(_) => Self::Unavailable(error.into()),
            LogError::NoSuchPartition(..) => Self::Failed(error.into()),
        }
    }
}
