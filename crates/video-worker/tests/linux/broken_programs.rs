//! Shell scripts that take the place of FFmpeg and go wrong.

use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use tempfile::TempDir;
use tokio::{sync::Notify, time::Instant};
use video_env::{BoxFuture, Clock, Ended, Env, Program, Programs};
use video_types::{FFMPEG_VERSION, LeaseToken, Timestamp};
use video_worker::{Call, CallError, Ffmpeg, JobFolders, Tool, UnusableFfmpeg};

use super::{Stored, files_in, options, until};

const FILE: &[u8] = b"not a video";

/// Runs a script instead of each program, within the limits of that program.
struct Scripted {
    programs: Arc<dyn Programs>,
    script: String,
}

impl Programs for Scripted {
    fn run(&self, program: Program) -> BoxFuture<'_, io::Result<Ended>> {
        let mut arguments = vec!["-c".into(), self.script.clone().into(), program.name.into()];
        arguments.extend(program.arguments);
        self.programs.run(Program {
            name: "sh".into(),
            arguments,
            ..program
        })
    }
}

/// The 15 minutes of a program are over when a test says so.
struct Skipping {
    clock: Arc<dyn Clock>,
    time_is_up: Arc<Notify>,
}

impl Clock for Skipping {
    fn now(&self) -> Timestamp {
        self.clock.now()
    }

    fn instant(&self) -> Instant {
        self.clock.instant()
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        if duration != Duration::from_secs(15 * 60) {
            return self.clock.sleep(duration);
        }
        let time_is_up = Arc::clone(&self.time_is_up);
        Box::pin(async move { time_is_up.notified().await })
    }
}

struct Worker {
    ffmpeg: Ffmpeg,
    folders: JobFolders,
    root: TempDir,
    time_is_up: Arc<Notify>,
}

impl Worker {
    async fn new(script: &str) -> Self {
        let mut env = Env::real();
        let answer = format!("echo $0 version {FFMPEG_VERSION}-0+deb13u1");
        env.programs = Arc::new(Scripted {
            programs: env.programs,
            script: format!("[ $1 = -version ] && {answer} && exit\necho $$ > pid\n{script}"),
        });
        let time_is_up = Arc::new(Notify::new());
        env.clock = Arc::new(Skipping {
            clock: env.clock,
            time_is_up: Arc::clone(&time_is_up),
        });
        let root = tempfile::tempdir().unwrap();
        let folders = JobFolders::open(env.clone(), root.path().to_owned()).await;
        let (chunks, _) = Stored::with(FILE);
        Self {
            ffmpeg: Ffmpeg::open(env, Arc::new(chunks)).await.unwrap(),
            folders: folders.unwrap(),
            root,
            time_is_up,
        }
    }

    async fn call(&self, folder: &Path) -> Result<Vec<u8>, CallError> {
        let (_, original) = Stored::with(FILE);
        let call = Call {
            tool: Tool::Ffmpeg,
            input_options: options("-threads 2"),
            output_options: vec![],
        };
        self.ffmpeg.call(call, &original, folder).await
    }

    /// Waits until neither a process nor a file of the job is left.
    async fn assert_clean(&self, process: &Path) {
        let jobs = self.root.path().join("jobs");
        until(|| !process.exists() && files_in(&jobs).is_empty()).await;
    }
}

fn process(folder: &Path) -> PathBuf {
    let pid = fs::read_to_string(folder.join("pid")).unwrap();
    Path::new("/proc").join(pid.trim())
}

/// What a script does to a job, and whether anything stays behind.
async fn result_of(script: &str) -> Result<Vec<u8>, CallError> {
    let worker = Worker::new(script).await;
    let folder = worker.folders.create(LeaseToken::new(7)).await.unwrap();
    let result = worker.call(folder.path()).await;
    let process = process(folder.path());
    drop(folder);
    worker.assert_clean(&process).await;
    result
}

#[tokio::test]
async fn a_program_that_crashes_costs_one_job() {
    let crashed = result_of("echo half > 000.m4s; kill -SEGV $$").await;
    let error = crashed.unwrap_err();
    assert!(matches!(error, CallError::Killed { .. }), "{error}");
    assert!(
        error
            .to_string()
            .starts_with("ffmpeg was killed (signal: 11"),
        "{error}"
    );
}

#[tokio::test]
async fn a_program_that_never_ends_costs_one_job() {
    let worker = Worker::new("echo half > 000.m4s; exec sleep 100000").await;
    let folder = worker.folders.create(LeaseToken::new(7)).await.unwrap();
    let time_passes = async {
        until(|| folder.path().join("000.m4s").exists()).await;
        worker.time_is_up.notify_one();
    };
    let (endless, ()) = tokio::join!(worker.call(folder.path()), time_passes);
    let error = endless.unwrap_err();
    assert!(matches!(error, CallError::TooSlow(Tool::Ffmpeg)), "{error}");
    assert_eq!(error.to_string(), "ffmpeg took longer than 15 minutes");
    let process = process(folder.path());
    drop(folder);
    worker.assert_clean(&process).await;
}

#[tokio::test]
async fn a_program_that_uses_too_much_memory_costs_one_job() {
    // Needs a buffer of this size, but has nothing to read into it.
    let hold = |size| format!("echo half > 000.m4s; exec dd if=/dev/null of=/dev/null bs={size}");
    let error = result_of(&hold("2G")).await.unwrap_err();
    assert!(error.to_string().contains("memory exhausted"), "{error}");
    let held = result_of(&hold("1G")).await;
    assert!(held.is_ok(), "{held:?}");
}

#[tokio::test]
async fn a_program_that_gives_up_says_why() {
    let address = "for address; do :; done";
    let refused = result_of(&format!(
        "{address}; echo \"$address: no index\" >&2; exit 1"
    ))
    .await;
    assert_eq!(refused.unwrap_err().to_string(), "the original: no index");
    let silent = result_of("exit 1").await.unwrap_err();
    assert_eq!(silent.to_string(), "ffmpeg gave no reason (exit status: 1)");
}

#[tokio::test]
async fn a_job_that_is_dropped_takes_its_program_and_its_files_with_it() {
    let worker = Worker::new("echo half > 000.m4s; exec sleep 100000").await;
    let folder = worker.folders.create(LeaseToken::new(7)).await.unwrap();
    let path = folder.path().to_owned();
    let process = tokio::select! {
        ended = worker.call(&path) => panic!("{ended:?}"),
        () = until(|| path.join("000.m4s").exists()) => process(&path),
    };
    drop(folder);
    worker.assert_clean(&process).await;
}

#[tokio::test]
async fn a_worker_with_another_ffmpeg_takes_no_jobs() {
    for (script, reason) in [
        (
            "echo ffmpeg version 7.1.5-0+deb13u1",
            "ffmpeg has version \"7.1.5\"",
        ),
        (
            "[ $0 = ffmpeg ] && echo ffmpeg version 7.1.6 || echo no",
            "ffprobe has version \"\"",
        ),
        ("exit 1", "cannot find out the version of ffmpeg"),
    ] {
        let mut env = Env::real();
        env.programs = Arc::new(Scripted {
            programs: env.programs,
            script: script.into(),
        });
        let opened = Ffmpeg::open(env, Arc::new(Stored::default())).await;
        let error: UnusableFfmpeg = opened.err().unwrap();
        assert!(error.to_string().starts_with(reason), "{error}");
    }
}
