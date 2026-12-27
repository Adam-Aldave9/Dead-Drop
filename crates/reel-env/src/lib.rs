//! The clock, network, disk, random numbers, blocking work and other programs, behind traits
//! that have a real and a simulated version.

#![allow(
    clippy::disallowed_methods,
    reason = "the only crate that may touch the real clock, disk, network and randomness"
)]

mod blocking;
mod clock;
#[cfg(feature = "redb")]
pub mod database;
mod disk;
mod network;
mod programs;
mod random;
#[cfg(feature = "sim")]
pub mod sim;

use std::{pin::Pin, sync::Arc, time::Duration};

pub use blocking::{Blocking, JobLost};
pub use clock::{Clock, TimedOut};
pub use disk::{DirEntry, Disk, EntryKind, File, Lock};
pub use network::{Connection, Listener, Network, Stream};
pub use programs::{Ended, Program, ProgramLimits, Programs};
pub use random::Random;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Everything a role may use from the outside world.
#[derive(Clone)]
pub struct Env {
    pub clock: Arc<dyn Clock>,
    pub network: Arc<dyn Network>,
    pub disk: Arc<dyn Disk>,
    pub programs: Arc<dyn Programs>,
    random: Arc<dyn Random>,
    blocking: Arc<dyn Blocking>,
}

impl Env {
    pub fn real() -> Self {
        Self {
            clock: Arc::new(clock::SystemClock),
            network: Arc::new(network::Tcp),
            disk: Arc::new(disk::LocalDisk),
            programs: Arc::new(programs::ChildProcesses),
            random: Arc::new(random::SystemRandom),
            blocking: Arc::new(blocking::ThreadPool),
        }
    }

    pub fn random_bytes<const N: usize>(&self) -> [u8; N] {
        let mut bytes = [0; N];
        self.random.fill(&mut bytes);
        bytes
    }

    pub async fn timeout<T>(
        &self,
        limit: Duration,
        work: impl Future<Output = T>,
    ) -> Result<T, TimedOut> {
        tokio::select! {
            biased;
            result = work => Ok(result),
            () = self.clock.sleep(limit) => Err(TimedOut),
        }
    }

    /// Runs slow or blocking work off the async threads. Once started, it always
    /// finishes, even if the caller stops waiting.
    pub async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, JobLost> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        self.start_blocking(move || {
            // The caller may have stopped waiting for the result.
            let _ = sender.send(work());
        });
        receiver.await.map_err(|_| JobLost)
    }

    /// The same for work whose result nobody waits for, such as cleaning up in a `Drop`.
    pub fn start_blocking(&self, work: impl FnOnce() + Send + 'static) {
        self.blocking.start(Box::new(work));
    }
}
