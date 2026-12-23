pub trait Blocking: Send + Sync {
    fn start(&self, work: Box<dyn FnOnce() + Send>);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("blocking work ended without a result")]
pub struct JobLost;

pub(crate) struct ThreadPool;

impl Blocking for ThreadPool {
    fn start(&self, work: Box<dyn FnOnce() + Send>) {
        // The runtime owns the job, and waits for it when it shuts down.
        drop(tokio::task::spawn_blocking(work));
    }
}
