use std::{
    error::Error, ffi::OsString, fmt, io, iter, path::Path, process::ExitStatus, sync::Arc,
    time::Duration,
};

use video_env::{Ended, Env, Program, ProgramLimits};
use video_types::{Chunks, FFMPEG_VERSION, Object, StoreError, ToolVersion};

use crate::{Reason, ToolFailure, source::Source};

const LIMITS: ProgramLimits = ProgramLimits {
    memory: 2 * 1024 * 1024 * 1024,
    cpu_time: Duration::from_secs(15 * 60),
};
/// How long a program may take on the clock.
const LONGEST_RUN: Duration = Duration::from_secs(15 * 60);

/// Without these two lists, a text file that is named like a video can make FFmpeg open other files
/// and addresses.
const ALLOWED_INPUTS: [&str; 4] = [
    "-protocol_whitelist",
    "http,tcp",
    "-format_whitelist",
    "mov,mp4,m4a,3gp,3g2,mj2,matroska,webm",
];

/// Runs FFmpeg's programs on originals, within limits.
pub struct Ffmpeg {
    pub(crate) env: Env,
    chunks: Arc<dyn Chunks>,
    pub(crate) version: ToolVersion,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tool {
    Ffmpeg,
    Ffprobe,
}

impl fmt::Display for Tool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Ffmpeg => "ffmpeg",
            Self::Ffprobe => "ffprobe",
        })
    }
}

/// What to do with an original. The address of the original goes between the two lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Call {
    pub tool: Tool,
    pub input_options: Vec<OsString>,
    pub output_options: Vec<OsString>,
}

#[derive(Debug, thiserror::Error)]
pub enum CallError {
    #[error("the original cannot be read")]
    Original(#[source] StoreError),
    #[error("the original cannot be served")]
    Server(#[source] io::Error),
    #[error("{tool} cannot be started")]
    NotStarted { tool: Tool, source: io::Error },
    #[error("{0} took longer than {minutes} minutes", minutes = LONGEST_RUN.as_secs() / 60)]
    TooSlow(Tool),
    /// It crashed, or it used up its time on the CPU.
    #[error("{tool} was killed ({status})")]
    Killed { tool: Tool, status: ExitStatus },
    /// It gave up by itself, for this reason.
    #[error("{0}")]
    Failed(Reason),
}

impl From<CallError> for ToolFailure {
    fn from(error: CallError) -> Self {
        Self(with_causes(&error))
    }
}

/// Nobody but the page sees an error of a job, so its reason names the causes as well.
pub(crate) fn with_causes(error: &dyn Error) -> Reason {
    let causes = iter::successors(Some(error), |&error| error.source());
    let causes: Vec<_> = causes.map(ToString::to_string).collect();
    Reason::new(&causes.join(": "))
}

/// The worker cannot take any jobs.
#[derive(Debug, thiserror::Error)]
pub enum UnusableFfmpeg {
    #[error("cannot find out the version of {tool}")]
    Unknown { tool: Tool, source: CallError },
    #[error("{tool} has version {found:?}, but the worker was tested with {FFMPEG_VERSION}")]
    OtherVersion { tool: Tool, found: String },
}

impl Ffmpeg {
    pub async fn open(env: Env, chunks: Arc<dyn Chunks>) -> Result<Self, UnusableFfmpeg> {
        let ffmpeg = Self {
            env,
            chunks,
            version: ToolVersion::current(),
        };
        for tool in [Tool::Ffmpeg, Tool::Ffprobe] {
            let ended = ffmpeg
                .run(tool, vec!["-version".into()], Path::new("/"))
                .await;
            let printed = ended
                .and_then(|ended| check(tool, ended, None))
                .map_err(|source| UnusableFfmpeg::Unknown { tool, source })?;
            let found = version(&String::from_utf8_lossy(&printed));
            if found != FFMPEG_VERSION {
                return Err(UnusableFfmpeg::OtherVersion { tool, found });
            }
        }
        Ok(ffmpeg)
    }

    /// Returns what the program prints. Its files go into `folder`. Dropping the future kills it.
    pub async fn call(
        &self,
        call: Call,
        original: &Object,
        folder: &Path,
    ) -> Result<Vec<u8>, CallError> {
        let chunks = Arc::clone(&self.chunks);
        let source = Source::open(&self.env, chunks, original.clone())
            .await
            .map_err(CallError::Server)?;
        let mut arguments: Vec<OsString> = vec!["-v".into(), "error".into()];
        arguments.extend(ALLOWED_INPUTS.map(OsString::from));
        arguments.extend(call.input_options);
        arguments.extend(["-i".into(), source.address().into()]);
        arguments.extend(call.output_options);
        let ended = self.run(call.tool, arguments, folder).await;
        if let Some(failure) = source.take_failure() {
            return Err(CallError::Original(failure));
        }
        check(call.tool, ended?, Some(source.address()))
    }

    async fn run(
        &self,
        tool: Tool,
        arguments: Vec<OsString>,
        folder: &Path,
    ) -> Result<Ended, CallError> {
        let running = self.env.programs.run(Program {
            name: tool.to_string(),
            arguments,
            folder: folder.to_owned(),
            limits: LIMITS,
        });
        let ended = self.env.timeout(LONGEST_RUN, running).await;
        ended
            .map_err(|_| CallError::TooSlow(tool))?
            .map_err(|source| CallError::NotStarted { tool, source })
    }
}

/// `address` means nothing to whoever reads the message, and it is another one each time.
fn check(tool: Tool, ended: Ended, address: Option<&str>) -> Result<Vec<u8>, CallError> {
    let status = ended.status;
    if status.success() {
        return Ok(ended.output);
    }
    if status.code().is_none() {
        return Err(CallError::Killed { tool, status });
    }
    let mut message = String::from_utf8_lossy(&ended.errors).into_owned();
    if let Some(address) = address {
        message = message.replace(address, "the original");
    }
    if message.trim().is_empty() {
        message = format!("{tool} gave no reason ({status})");
    }
    Err(CallError::Failed(Reason::new(&message)))
}

/// From a first line such as `ffmpeg version 7.1.6-0+deb13u1 Copyright (c) 2000-2025 ...`.
fn version(printed: &str) -> String {
    let full = printed.split_whitespace().nth(2).unwrap_or_default();
    full.split('-').next().unwrap_or_default().to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reason_of_a_failure_names_its_causes() {
        let busy = StoreError::Unavailable("no node answers".into());
        let ToolFailure(reason) = CallError::Original(busy).into();
        assert_eq!(
            reason.as_str(),
            "the original cannot be read: the store cannot answer right now: no node answers"
        );
    }

    #[test]
    fn a_debian_build_counts_as_the_version_that_it_packages() {
        let first_line = "ffmpeg version 7.1.6-0+deb13u1 Copyright (c) 2000-2025 the FFmpeg";
        assert_eq!(version(first_line), "7.1.6");
        assert_eq!(version("ffprobe version 7.1.1 Copyright (c)"), "7.1.1");
        assert_eq!(version("ffmpeg version N-118193-g5f38c82536"), "N");
        assert_eq!(version(""), "");
    }
}
