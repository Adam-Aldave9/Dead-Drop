//! Real programs under real limits, which only Linux has.

#![cfg(target_os = "linux")]
#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{fs, os::unix::process::ExitStatusExt, path::Path, time::Duration};

use video_env::{Ended, Env, Program, ProgramLimits};

const MIB: usize = 1024 * 1024;
const SIGKILL: i32 = 9;
const LIMITS: ProgramLimits = ProgramLimits {
    memory: 64 * MIB as u64,
    cpu_time: Duration::from_secs(1),
};

fn shell(script: &str, folder: &Path) -> Program {
    Program {
        name: "sh".into(),
        arguments: vec!["-c".into(), script.into()],
        folder: folder.to_owned(),
        limits: LIMITS,
    }
}

async fn run(script: &str) -> Ended {
    let program = shell(script, Path::new("/tmp"));
    Env::real().programs.run(program).await.unwrap()
}

#[tokio::test]
async fn a_program_runs_in_its_folder_with_nothing_but_a_path() {
    let ended = run("pwd; cat; echo oops >&2; ulimit -c; exit 3").await;
    assert_eq!(ended.status.code(), Some(3));
    assert_eq!(ended.output, b"/tmp\n0\n");
    assert_eq!(ended.errors, b"oops\n");

    let names = run("export -p | sed 's/=.*//' | grep -v PWD").await;
    assert_eq!(String::from_utf8(names.output).unwrap(), "export PATH\n");
}

#[tokio::test]
async fn a_program_gets_no_more_memory_than_its_limit() {
    let copy = |size| format!("dd if=/dev/zero of=/dev/null count=1 bs={size}M");
    assert!(run(&copy(16)).await.status.success());
    let ended = run(&copy(80)).await;
    let errors = String::from_utf8(ended.errors).unwrap();
    assert_eq!(ended.status.code(), Some(1), "{errors}");
    assert!(errors.contains("memory exhausted"), "{errors}");
}

#[tokio::test]
async fn a_program_that_uses_up_its_time_on_the_cpu_is_killed() {
    let ended = run("while :; do :; done").await;
    assert_eq!(ended.status.signal(), Some(SIGKILL));
}

#[tokio::test]
async fn a_program_that_prints_too_much_still_ends() {
    let zeros = format!("head -c {} /dev/zero", 3 * MIB);
    let ended = run(&format!("{zeros}; {zeros} >&2; echo end")).await;
    assert!(ended.status.success());
    assert_eq!((ended.output.len(), ended.errors.len()), (MIB, MIB));
}

#[tokio::test]
async fn a_program_that_does_not_exist_is_an_error() {
    let mut program = shell("", Path::new("/tmp"));
    program.name = "no-such-program".into();
    let ended = Env::real().programs.run(program).await.unwrap();
    assert!(!ended.status.success());
    let errors = String::from_utf8(ended.errors).unwrap();
    assert!(errors.contains("no-such-program"), "{errors}");
}

#[tokio::test]
async fn a_program_dies_when_nobody_waits_for_it() {
    let folder = tempfile::tempdir().unwrap();
    let pid = folder.path().join("pid");
    let env = Env::real();
    let script = "echo $$ > new; mv new pid; exec sleep 100000";
    tokio::select! {
        ended = env.programs.run(shell(script, folder.path())) => panic!("{ended:?}"),
        () = until(|| pid.exists()) => {}
    }
    let pid = fs::read_to_string(pid).unwrap();
    let process = Path::new("/proc").join(pid.trim());
    until(|| !process.exists()).await;
}

async fn until(is_so: impl Fn() -> bool) {
    let env = Env::real();
    let waiting = async {
        while !is_so() {
            env.clock.sleep(Duration::from_millis(5)).await;
        }
    };
    let limit = Duration::from_secs(20);
    env.timeout(limit, waiting).await.unwrap();
}
