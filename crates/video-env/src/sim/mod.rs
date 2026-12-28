//! Simulated versions, for code that runs inside a turmoil host.

mod disk;

use std::{
    io,
    net::SocketAddr,
    sync::{Arc, LazyLock, Mutex, PoisonError},
    time::Duration,
};

use rand::{Rng, SeedableRng, rngs::StdRng};
use tokio::time::Instant;
use turmoil::net::{TcpListener, TcpStream};
use video_types::Timestamp;

pub use disk::{Fault, SimDisk};

use crate::{
    Blocking, BoxFuture, Clock, Connection, Ended, Env, Listener, Network, Program, Programs,
    Random,
};

impl Env {
    /// Create this once per host and clone it for each start. A host that restarts
    /// with a new one would draw the same random numbers again.
    pub fn simulated(seed: u64, disk: SimDisk) -> Self {
        Self {
            clock: Arc::new(SimClock),
            network: Arc::new(SimNetwork),
            disk: Arc::new(disk),
            programs: Arc::new(NoPrograms),
            random: Arc::new(SeededRandom(Mutex::new(StdRng::seed_from_u64(seed)))),
            blocking: Arc::new(InPlace),
        }
    }

    /// Lets every blocking job wait for up to this long before it starts, as if all threads were
    /// busy. Otherwise nothing else could happen between two jobs.
    #[must_use]
    pub fn with_busy_threads(mut self, longest_wait: Duration) -> Self {
        self.blocking = Arc::new(Busy {
            random: Arc::clone(&self.random),
            longest_wait,
        });
        self
    }
}

struct SimClock;

impl Clock for SimClock {
    #[expect(
        clippy::expect_used,
        reason = "only simulations run this, and they should fail loudly"
    )]
    fn now(&self) -> Timestamp {
        turmoil::since_epoch()
            .expect("the simulated clock only works inside a turmoil host")
            .into()
    }

    /// The tokio clock of each host begins at the real time at which the host was started. A test
    /// that compares the times of two hosts would then depend on how busy the computer is.
    fn instant(&self) -> Instant {
        static START: LazyLock<Instant> = LazyLock::new(Instant::now);
        *START + turmoil::sim_elapsed().unwrap_or_default()
    }
}

struct SimNetwork;

impl Network for SimNetwork {
    fn listen(&self, address: SocketAddr) -> BoxFuture<'_, io::Result<Box<dyn Listener>>> {
        Box::pin(async move {
            let listener = TcpListener::bind(address).await?;
            Ok(Box::new(listener) as Box<dyn Listener>)
        })
    }

    fn connect<'a>(&'a self, host: &'a str, port: u16) -> BoxFuture<'a, io::Result<Connection>> {
        Box::pin(async move {
            let stream = TcpStream::connect((host, port)).await?;
            Ok(Box::new(stream) as Connection)
        })
    }
}

impl Listener for TcpListener {
    fn accept(&self) -> BoxFuture<'_, io::Result<(Connection, SocketAddr)>> {
        Box::pin(async move {
            let (stream, peer) = TcpListener::accept(self).await?;
            Ok((Box::new(stream) as Connection, peer))
        })
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        TcpListener::local_addr(self)
    }
}

/// A simulation cannot repeat what a real program does.
struct NoPrograms;

impl Programs for NoPrograms {
    fn run(&self, _: Program) -> BoxFuture<'_, io::Result<Ended>> {
        Box::pin(async { Err(io::ErrorKind::Unsupported.into()) })
    }
}

struct SeededRandom(Mutex<StdRng>);

impl Random for SeededRandom {
    fn fill(&self, bytes: &mut [u8]) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .fill_bytes(bytes);
    }
}

/// Real threads would make each replay different.
struct InPlace;

impl Blocking for InPlace {
    fn start(&self, work: Box<dyn FnOnce() + Send>) {
        work();
    }
}

struct Busy {
    random: Arc<dyn Random>,
    longest_wait: Duration,
}

impl Blocking for Busy {
    fn start(&self, work: Box<dyn FnOnce() + Send>) {
        let mut lot = [0];
        self.random.fill(&mut lot);
        let wait = self.longest_wait * u32::from(lot[0]) / u32::from(u8::MAX);
        // The runtime owns the job, and drops it when the host dies.
        drop(tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            work();
        }));
    }
}
