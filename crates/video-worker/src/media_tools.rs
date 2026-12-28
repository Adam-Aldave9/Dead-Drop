use std::{
    fmt,
    path::{Path, PathBuf},
};

use video_env::BoxFuture;
use video_types::{Job, Object, Plan, ToolVersion};

/// Does the work of one job. The real version runs FFmpeg, and simulations use a fake.
pub trait MediaTools: Send + Sync {
    /// The only one whose jobs these tools can do.
    fn version(&self) -> &ToolVersion;

    /// Leaves the files it makes in `folder`, which is empty and belongs to this run alone.
    /// Dropping the future ends the work.
    fn run<'a>(
        &'a self,
        job: &'a Job,
        original: &'a Object,
        folder: &'a Path,
    ) -> BoxFuture<'a, Result<ToolOutput, ToolFailure>>;
}

/// Becomes a [`JobOutput`](video_types::JobOutput) once its files are stored as chunks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolOutput {
    Planned(Plan),
    /// The file cannot be processed. Trying again would not help.
    Refused(Reason),
    Encoded(EncodedFiles),
}

/// The sound, or one part of a rendition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedFiles {
    pub init: PathBuf,
    /// As a playlist names it, such as `avc1.4d401e`.
    pub codec: String,
    pub segments: Vec<SegmentFile>,
}

/// Fits into one chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentFile {
    pub path: PathBuf,
    pub duration_micros: u32,
}

/// The job may work on another try.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ToolFailure(pub Reason);

/// Text for the page. Some of it comes from FFmpeg, and all of it is kept in the metadata, so only
/// the start of a long message counts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reason(String);

impl Reason {
    /// In characters.
    const LONGEST: usize = 500;

    pub fn new(message: &str) -> Self {
        Self(message.trim().chars().take(Self::LONGEST).collect())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_reason_is_cut_between_characters() {
        let reason = Reason::new(&format!("\n{}", "é".repeat(Reason::LONGEST + 1)));
        assert_eq!(reason.as_str(), "é".repeat(Reason::LONGEST));
        assert_eq!(Reason::new(" no such file\n").as_str(), "no such file");
    }
}
