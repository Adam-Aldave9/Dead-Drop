//! What a run did, for comparing it with another run.

use std::{
    hash::{DefaultHasher, Hasher},
    io, mem,
    sync::{Arc, LazyLock, Mutex},
};

use tracing::{Dispatch, subscriber::NoSubscriber};
use tracing_subscriber::{EnvFilter, fmt::MakeWriter};

/// openraft writes the real time into its log lines. turmoil logs every message.
const LINES: &str = "debug,openraft=off,h2=off,hyper=off,tonic=off,tower=off,turmoil=trace";
const MESSAGES_PER_HASH: usize = 1_000;

/// While there is only one subscriber, tracing asks the thread that comes to a log line first
/// whether anyone wants it. A test without a subscriber would then hide the line from all others.
/// With two, that is over before a trace adds its own.
static OTHER_SUBSCRIBERS: LazyLock<[Dispatch; 2]> =
    LazyLock::new(|| [(); 2].map(|()| Dispatch::new(NoSubscriber::default())));

/// Everything that a run logged, and the order of all its messages. Those are only hashed, because
/// there are far too many of them.
pub fn of<T>(run: impl FnOnce() -> T) -> Vec<String> {
    logged(LINES, run)
}

/// The lines of a run that this filter lets through.
pub fn logged<T>(filter: &str, run: impl FnOnce() -> T) -> Vec<String> {
    LazyLock::force(&OTHER_SUBSCRIBERS);
    let trace = Trace::default();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::new(filter))
        .with_ansi(false)
        .without_time()
        .with_writer(trace.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    let mut lines = trace.0.lock().unwrap();
    lines.end_hash();
    mem::take(&mut lines.lines)
}

#[derive(Clone, Default)]
struct Trace(Arc<Mutex<Lines>>);

#[derive(Default)]
struct Lines {
    lines: Vec<String>,
    messages: usize,
    hash: DefaultHasher,
}

impl Lines {
    fn end_hash(&mut self) {
        let hash = mem::take(&mut self.hash).finish();
        let messages = mem::take(&mut self.messages);
        if messages > 0 {
            self.lines.push(format!("{messages} messages: {hash:x}"));
        }
    }
}

impl io::Write for Trace {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        let mut lines = self.0.lock().unwrap();
        let text = String::from_utf8_lossy(line);
        if text.contains(" turmoil: ") {
            // The bytes come last. They differ, because hyper dates each answer with the real time.
            let message = text.split('[').next().unwrap_or_default();
            lines.hash.write(message.as_bytes());
            lines.messages += 1;
            if lines.messages == MESSAGES_PER_HASH {
                lines.end_hash();
            }
        } else {
            lines.end_hash();
            lines.lines.push(text.trim_end().to_owned());
        }
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl MakeWriter<'_> for Trace {
    type Writer = Self;

    fn make_writer(&self) -> Self {
        self.clone()
    }
}
