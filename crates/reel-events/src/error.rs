use reel_types::{Partition, StoreError, Topic};

#[derive(Debug, thiserror::Error)]
pub(crate) enum LogError {
    #[error("the event log did not answer in time")]
    NoAnswer,
    #[error("{0} has no partition {1}")]
    NoSuchPartition(Topic, Partition),
}

impl From<LogError> for StoreError {
    fn from(error: LogError) -> Self {
        match error {
            LogError::NoAnswer => Self::Unavailable(error.into()),
            LogError::NoSuchPartition(..) => Self::Failed(error.into()),
        }
    }
}
