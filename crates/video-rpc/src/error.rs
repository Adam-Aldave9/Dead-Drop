use std::error::Error;

use tonic::{Code, Status};
use video_env::{JobLost, TimedOut};
use video_types::{InvalidObject, StoreError};

/// Why a call to another node brought no usable answer.
#[derive(Debug, thiserror::Error)]
pub enum RpcError {
    /// The node may have carried out the call all the same.
    #[error("the connection to the node failed")]
    Connection(#[source] Status),
    #[error("the node did not answer in time")]
    TooSlow(#[from] TimedOut),
    #[error("the node could not answer: {}", .0.message())]
    Failed(Status),
    /// This node knows the newer map by now, so the caller can choose the homes again.
    #[error("the request was based on an old cluster map")]
    OldMap,
    #[error("cannot understand the node")]
    Malformed(#[from] Malformed),
    #[error(transparent)]
    JobLost(#[from] JobLost),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Malformed {
    #[error("an ID must have {expected} bytes, not {actual}")]
    Id { expected: usize, actual: usize },
    #[error("the message lacks its {0}")]
    Missing(&'static str),
    #[error("{actual} answers came for {expected} questions")]
    AnswerCount { expected: usize, actual: usize },
    #[error("at most {limit} bytes can be sent, not {size}")]
    TooLarge { size: u64, limit: u64 },
    #[error("the data does not have the {0} bytes that were announced")]
    WrongSize(usize),
    #[error("the list of live chunks is damaged")]
    LiveList,
    #[error("{0} is outside its range")]
    OutOfRange(&'static str),
    #[error(transparent)]
    Object(#[from] InvalidObject),
}

/// Why a node cannot answer a Raft message.
#[derive(Debug, thiserror::Error)]
pub enum RaftError {
    #[error("cannot read the message")]
    Json(#[from] serde_json::Error),
    #[error("Raft has stopped")]
    Stopped(#[source] Box<dyn Error + Send + Sync>),
}

impl From<Status> for RpcError {
    fn from(status: Status) -> Self {
        // tonic names a source only if the call failed on the way. An answer has none.
        if status.source().is_some() {
            Self::Connection(status)
        } else {
            Self::Failed(status)
        }
    }
}

impl From<RpcError> for StoreError {
    fn from(error: RpcError) -> Self {
        match &error {
            RpcError::Connection(_) | RpcError::TooSlow(_) | RpcError::OldMap => {
                Self::Unavailable(error.into())
            }
            RpcError::Failed(status) if status.code() == Code::Unavailable => {
                Self::Unavailable(error.into())
            }
            RpcError::Failed(_) | RpcError::Malformed(_) | RpcError::JobLost(_) => {
                Self::Failed(error.into())
            }
        }
    }
}

impl From<Malformed> for Status {
    fn from(malformed: Malformed) -> Self {
        Self::invalid_argument(malformed.to_string())
    }
}
