//! Simulated versions, for code that runs inside a turmoil host.

mod disk;

use std::{
    io,
    net::SocketAddr,
    sync::{Arc, Mutex, PoisonError},
};

use rand::{Rng, SeedableRng, rngs::StdRng};
use reel_types::Timestamp;
use turmoil::net::{TcpListener, TcpStream};

pub use disk::{Fault, SimDisk};

use crate::{Blocking, BoxFuture, Clock, Connection, Env, Listener, Network, Random};

impl Env {
    /// Create this once per host and clone it for each start. A host that restarts
    /// with a new one would draw the same random numbers again.
    pub fn simulated(seed: u64, disk: SimDisk) -> Self {
        Self {
            clock: Arc::new(SimClock),
            network: Arc::new(SimNetwork),
            disk: Arc::new(disk),
            random: Arc::new(SeededRandom(Mutex::new(StdRng::seed_from_u64(seed)))),
            blocking: Arc::new(InPlace),
        }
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
