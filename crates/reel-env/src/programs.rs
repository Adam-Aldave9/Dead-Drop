use std::{
    env,
    ffi::OsString,
    io,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
};

use crate::BoxFuture;

/// How much is kept of each stream that a program writes to.
const KEPT: u64 = 1024 * 1024;

pub trait Programs: Send + Sync {
    /// Runs a program until it ends. Dropping the future kills it.
    ///
    /// Has no timeout of its own, so wrap it in [`Env::timeout`](crate::Env::timeout).
    fn run(&self, program: Program) -> BoxFuture<'_, io::Result<Ended>>;
}

/// It gets an empty input, and no environment but `PATH`. A proxy setting, for example, would send
/// FFmpeg's requests elsewhere.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Program {
    pub name: String,
    pub arguments: Vec<OsString>,
    /// Where it starts.
    pub folder: PathBuf,
    pub limits: ProgramLimits,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProgramLimits {
    /// The address space, in bytes. A program that asks for more gets an error.
    pub memory: u64,
    /// Of all its threads together, in whole seconds. A program that uses it up is killed.
    pub cpu_time: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ended {
    pub status: ExitStatus,
    /// Only the first MiB of it, and the same for `errors`.
    pub output: Vec<u8>,
    pub errors: Vec<u8>,
}

/// Starts each program through `prlimit`, which only Linux has. It sets the limits and then turns
/// into the program.
pub(crate) struct ChildProcesses;

impl Programs for ChildProcesses {
    fn run(&self, program: Program) -> BoxFuture<'_, io::Result<Ended>> {
        Box::pin(run(program))
    }
}

async fn run(program: Program) -> io::Result<Ended> {
    let ProgramLimits { memory, cpu_time } = program.limits;
    let mut child = Command::new("prlimit")
        .arg(format!("--as={memory}"))
        .arg(format!("--cpu={}", cpu_time.as_secs()))
        // A crash would otherwise leave a file as large as the program's memory.
        .arg("--core=0")
        .arg("--")
        .arg(program.name)
        .args(program.arguments)
        .current_dir(program.folder)
        .env_clear()
        .envs(env::var_os("PATH").map(|path| ("PATH", path)))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let (output, errors) = (child.stdout.take(), child.stderr.take());
    let (output, errors, status) =
        tokio::try_join!(start_of(output), start_of(errors), child.wait())?;
    Ok(Ended {
        status,
        output,
        errors,
    })
}

/// Also reads the rest, because a program waits once nobody empties its pipe.
async fn start_of(stream: Option<impl AsyncRead + Unpin>) -> io::Result<Vec<u8>> {
    let mut start = Vec::new();
    if let Some(mut stream) = stream {
        (&mut stream).take(KEPT).read_to_end(&mut start).await?;
        tokio::io::copy(&mut stream, &mut tokio::io::sink()).await?;
    }
    Ok(start)
}
