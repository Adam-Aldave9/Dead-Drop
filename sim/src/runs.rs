//! Many runs at once, from seeds and from the files in `sim/schedules/`.
//!
//! A run that fails is saved as such a file, with its faults. Its seed alone would not be enough:
//! once the code draws random numbers in another order, a seed leads to other faults.

use std::{
    cell::RefCell,
    env,
    ops::Range,
    panic::{self, AssertUnwindSafe, catch_unwind},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, Once,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use video_env::Env;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Run<F> {
    /// Decides everything but the faults, such as how long each message takes.
    pub seed: u64,
    pub faults: Vec<F>,
}

fn folder(suite: &str) -> PathBuf {
    let sim = Path::new(env!("CARGO_MANIFEST_DIR"));
    sim.join("schedules").join(suite)
}

/// The saved runs of a suite, by name.
fn saved<F: DeserializeOwned>(suite: &str) -> Vec<(String, Run<F>)> {
    let Ok(files) = Env::real().disk.read_dir(&folder(suite)) else {
        return Vec::new();
    };
    let names = files.into_iter().filter_map(|file| {
        let is_run = file.path.extension().is_some_and(|ending| ending == "json");
        let name = file.path.file_stem()?.to_str()?;
        is_run.then(|| format!("{suite}/{name}"))
    });
    names.map(|name| (name.clone(), load(&name))).collect()
}

/// Reads the run with this name, such as `cluster/seed-7`.
pub fn load<F: DeserializeOwned>(name: &str) -> Run<F> {
    let path = folder(name).with_extension("json");
    let file = Env::real().disk.open(&path).unwrap();
    let mut json = vec![0; file.size().unwrap() as usize];
    file.read_at(0, &mut json).unwrap();
    serde_json::from_slice(&json).unwrap_or_else(|error| panic!("{path:?}: {error}"))
}

/// Returns the name of the saved run.
fn save(suite: &str, run: &Run<impl Serialize>) -> String {
    let disk = Env::real().disk;
    // It exists already, except for the first run of a suite.
    let _ = disk.create_dir(&folder(suite));
    let name = format!("{suite}/seed-{}", run.seed);
    let mut json = serde_json::to_vec_pretty(run).unwrap();
    json.push(b'\n');
    let path = folder(&name).with_extension("json");
    let file = disk.open_or_create(&path).unwrap();
    file.set_len(0).unwrap();
    file.write_at(0, &json).unwrap();
    name
}

/// The seeds in `VIDEO_SEEDS`, which is one of them or a range, such as `7` or `1000..2000`.
pub fn chosen_seeds() -> Option<Range<u64>> {
    let chosen = env::var("VIDEO_SEEDS").ok()?;
    let number = |text: &str| text.parse().unwrap();
    Some(match chosen.split_once("..") {
        Some((first, end)) => number(first)..number(end),
        None => number(&chosen)..number(&chosen) + 1,
    })
}

/// Tries every saved run of the suite and then these seeds. `VIDEO_SEEDS` replaces both with other
/// seeds, and `VIDEO_RUN` with the name of one saved run.
///
/// Saves the seeds that fail, and returns how many runs there were.
pub fn check<F>(
    suite: &str,
    seeds: Range<u64>,
    draw: impl Fn(u64) -> Vec<F>,
    check: impl Fn(&Run<F>) + Sync,
) -> usize
where
    F: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
{
    let drawn = |seeds: Range<u64>| {
        let drawn = seeds.map(|seed| {
            let faults = draw(seed);
            (None, Run { seed, faults })
        });
        drawn.collect::<Vec<_>>()
    };
    let runs = match (env::var("VIDEO_RUN"), chosen_seeds()) {
        (Ok(name), _) => vec![(Some(name.clone()), load(&name))],
        (Err(_), Some(chosen)) => drawn(chosen),
        (Err(_), None) => {
            let saved = saved(suite)
                .into_iter()
                .map(|(name, run)| (Some(name), run));
            saved.chain(drawn(seeds)).collect()
        }
    };

    let failed = Arc::new(Mutex::new(Vec::new()));
    on_every_core(&runs, |(name, run)| {
        let (suite, name) = (suite.to_owned(), name.clone());
        let (failing, failed) = (run.clone(), Arc::clone(&failed));
        let on_failure = move |reason: &str| {
            let name = name.unwrap_or_else(|| save(&suite, &failing));
            eprintln!(
                "{name} failed: {}",
                serde_json::to_string(&failing).unwrap()
            );
            failed.lock().unwrap().push(format!("{name}: {reason}"));
        };
        watch(on_failure, || check(run));
    });
    let mut failed = failed.lock().unwrap();
    failed.sort();
    assert!(failed.is_empty(), "failed runs: {failed:#?}");
    runs.len()
}

pub fn on_every_core<T: Sync>(items: &[T], work: impl Fn(&T) + Sync) {
    let next = AtomicUsize::new(0);
    thread::scope(|scope| {
        for _ in 0..thread::available_parallelism().map_or(1, usize::from) {
            scope.spawn(|| {
                while let Some(item) = items.get(next.fetch_add(1, Ordering::Relaxed)) {
                    work(item);
                }
            });
        }
    });
}

type OnFailure = Box<dyn FnOnce(&str)>;

thread_local! {
    static ON_FAILURE: RefCell<Option<OnFailure>> = const { RefCell::new(None) };
}

/// Reports the first panic at once. When a task panics, tokio drops the others in a way that can
/// panic again, and that ends the whole process.
fn watch(on_failure: impl FnOnce(&str) + 'static, run: impl FnOnce()) {
    static HOOK: Once = Once::new();
    HOOK.call_once(|| {
        let usual = panic::take_hook();
        panic::set_hook(Box::new(move |panic| {
            usual(panic);
            if let Some(on_failure) = ON_FAILURE.take() {
                on_failure(panic.payload_as_str().unwrap_or("no message"));
            }
        }));
    });
    ON_FAILURE.set(Some(Box::new(on_failure)));
    let _ = catch_unwind(AssertUnwindSafe(run));
    ON_FAILURE.take();
}
