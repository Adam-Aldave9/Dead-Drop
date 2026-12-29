//! How an original becomes HLS: the plan, the jobs that follow from it, and what they have made.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt, iter,
    num::NonZeroU32,
    str::FromStr,
    time::Duration,
};

use serde::{Deserialize, Serialize};

use crate::{ChunkId, FileKind, JobId, ObjectId, VersionNumber};

/// The FFmpeg that the worker was tested with.
pub const FFMPEG_VERSION: &str = "7.1.6";

/// Raise it with every change to the rules of a plan or to a command for FFmpeg.
const RECIPE: u32 = 2;

/// Longer videos are not processed. A small file can claim to be years long, and its jobs would
/// fill the memory of every metadata node.
pub const LONGEST_VIDEO: Duration = Duration::from_secs(12 * 60 * 60);

/// What the longest video needs: parts of 30 seconds in two renditions, and the sound.
pub const MOST_JOBS: u64 = LONGEST_VIDEO.as_secs() / 30 * 2 + 1;

/// What runs a job. Another version may make other bytes from the same settings.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ToolVersion(String);

impl ToolVersion {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    /// The version that this build gives to new jobs.
    pub fn current() -> Self {
        Self(format!("ffmpeg {FFMPEG_VERSION}, recipe {RECIPE}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The pixels on the short side of a rendition, which also name it. Written as `360p`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Quality(u16);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("a quality is a number of pixels followed by a p, such as 360p")]
pub struct InvalidQuality;

impl Quality {
    pub const fn new(short_side: u16) -> Self {
        Self(short_side)
    }

    pub const fn short_side(self) -> u16 {
        self.0
    }
}

impl fmt::Display for Quality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}p", self.0)
    }
}

impl FromStr for Quality {
    type Err = InvalidQuality;

    /// Accepts only what `Display` writes, so that each quality has one address.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let number = text.strip_suffix('p').ok_or(InvalidQuality)?;
        let quality = Self(number.parse().map_err(|_| InvalidQuality)?);
        (quality.to_string() == text)
            .then_some(quality)
            .ok_or(InvalidQuality)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FrameRate {
    #[serde(rename = "24000/1001")]
    Fps23_976,
    #[serde(rename = "24")]
    Fps24,
    #[serde(rename = "25")]
    Fps25,
    #[serde(rename = "30000/1001")]
    Fps29_97,
    #[serde(rename = "30")]
    Fps30,
}

impl FrameRate {
    pub const ALL: [Self; 5] = [
        Self::Fps23_976,
        Self::Fps24,
        Self::Fps25,
        Self::Fps29_97,
        Self::Fps30,
    ];

    /// So many frames in so many seconds.
    pub const fn fraction(self) -> (u32, u32) {
        match self {
            Self::Fps23_976 => (24_000, 1_001),
            Self::Fps24 => (24, 1),
            Self::Fps25 => (25, 1),
            Self::Fps29_97 => (30_000, 1_001),
            Self::Fps30 => (30, 1),
        }
    }
}

/// How to make HLS from one original. It spells out every value, so that all parts fit together
/// even if workers run different versions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub timing: Timing,
    /// As many as the file claims to have.
    pub frames: NonZeroU32,
    pub segments_per_part: NonZeroU32,
    pub renditions: BTreeMap<Quality, Rendition>,
    /// In bits per second. `None` if the original is silent.
    pub sound_bitrate: Option<u32>,
}

/// What the sound and every part of a video have in common.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Timing {
    /// The start time that the file itself gives.
    pub origin_micros: i64,
    pub frame_rate: FrameRate,
    pub frames_per_keyframe: NonZeroU32,
    pub keyframes_per_segment: NonZeroU32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rendition {
    pub width: u32,
    pub height: u32,
    /// In bits per second.
    pub max_bitrate: u32,
}

/// A stretch of the video that one job encodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Part {
    /// Counted from 0.
    pub number: u32,
    pub first_frame: u32,
    pub frames: u32,
    /// The last part runs to the end of the file, even if that is not where the file claims it is.
    pub is_last: bool,
}

impl Timing {
    pub fn frames_per_segment(&self) -> NonZeroU32 {
        self.frames_per_keyframe
            .saturating_mul(self.keyframes_per_segment)
    }
}

impl Plan {
    pub fn part_count(&self) -> u32 {
        self.frames.get().div_ceil(self.frames_per_part())
    }

    pub fn job_count(&self) -> u64 {
        let renditions = u64::try_from(self.renditions.len()).unwrap_or(u64::MAX);
        let parts = renditions.saturating_mul(self.part_count().into());
        parts.saturating_add(self.sound_bitrate.is_some().into())
    }

    /// The same parts for every rendition.
    pub fn parts(&self) -> impl Iterator<Item = Part> + use<> {
        let (frames, length, count) =
            (self.frames.get(), self.frames_per_part(), self.part_count());
        (0..count).map(move |number| {
            let first_frame = number.saturating_mul(length);
            Part {
                number,
                first_frame,
                frames: length.min(frames.saturating_sub(first_frame)),
                is_last: number.saturating_add(1) == count,
            }
        })
    }

    /// The jobs that together carry out the plan.
    pub fn jobs(&self, original: ObjectId, tool: &ToolVersion) -> Vec<Job> {
        let timing = self.timing;
        let sound = self
            .sound_bitrate
            .map(|bitrate| Task::Sound { timing, bitrate });
        let parts = self.renditions.iter().flat_map(|(&quality, &rendition)| {
            self.parts().map(move |part| Task::Part {
                quality,
                rendition,
                timing,
                part,
            })
        });
        let tasks = sound.into_iter().chain(parts);
        tasks
            .map(|task| Job::new(original, tool.clone(), task))
            .collect()
    }

    fn frames_per_part(&self) -> u32 {
        let segment = self.timing.frames_per_segment();
        segment.saturating_mul(self.segments_per_part).get()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    /// Travels with the job, because another version may compute it differently.
    pub id: JobId,
    pub original: ObjectId,
    pub tool: ToolVersion,
    pub task: Task,
}

/// What a job does, with all its settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Task {
    /// Looks at the original and plans the other jobs.
    Probe,
    Sound {
        timing: Timing,
        bitrate: u32,
    },
    Part {
        quality: Quality,
        rendition: Rendition,
        timing: Timing,
        part: Part,
    },
}

impl Job {
    /// The one that plans the others. `None` if the file is no video.
    pub fn first(kind: FileKind, original: ObjectId, tool: ToolVersion) -> Option<Self> {
        kind.is_video()
            .then(|| Self::new(original, tool, Task::Probe))
    }

    pub fn new(original: ObjectId, tool: ToolVersion, task: Task) -> Self {
        // Only the tool is free text. It comes last, so two different jobs never read the same.
        let text = format!("{original} {} {}", task.settings(), tool.as_str());
        Self {
            id: JobId::from_bytes(blake3::hash(text.as_bytes()).into()),
            original,
            tool,
            task,
        }
    }
}

impl Task {
    /// Names every field, so that a new one cannot be left out of the job's ID.
    fn settings(&self) -> String {
        match *self {
            Self::Probe => "probe".into(),
            Self::Sound { timing, bitrate } => format!("sound {} {bitrate}", timing.settings()),
            Self::Part {
                quality,
                rendition,
                timing,
                part,
            } => {
                let Rendition {
                    width,
                    height,
                    max_bitrate,
                } = rendition;
                let Part {
                    number,
                    first_frame,
                    frames,
                    is_last,
                } = part;
                let timing = timing.settings();
                format!(
                    "part {quality} {width} {height} {max_bitrate} {timing} \
                     {number} {first_frame} {frames} {is_last}"
                )
            }
        }
    }
}

impl Timing {
    fn settings(&self) -> String {
        let Self {
            origin_micros,
            frame_rate,
            frames_per_keyframe,
            keyframes_per_segment,
        } = self;
        let (frames, seconds) = frame_rate.fraction();
        format!("{origin_micros} {frames}/{seconds} {frames_per_keyframe} {keyframes_per_segment}")
    }
}

/// What a finished job reports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobOutput {
    Planned(Plan),
    /// The file cannot be processed, for this reason. Trying again would not help.
    Refused(String),
    Encoded(Encoded),
}

/// The sound, or one part of a rendition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Encoded {
    /// A player needs this chunk before it can play any of the segments.
    pub init: ChunkId,
    /// As a playlist names it, such as `avc1.4d401e`.
    pub codec: String,
    pub segments: Vec<Segment>,
}

/// A few seconds of picture or sound, in a chunk of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Segment {
    pub chunk: ChunkId,
    pub size: u32,
    pub duration_micros: u32,
}

/// What has become of one original so far. All videos with this original share it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Processing {
    pub progress: Progress,
    /// The jobs that were given up. They only run again if someone asks for it.
    pub failed: BTreeMap<JobId, FailedJob>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Progress {
    /// The first job is not done.
    Unplanned,
    /// The file cannot be processed, for this reason.
    Refused(String),
    Planned(Planned),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Planned {
    pub plan: Plan,
    /// `None` until its job is done, and for good if the original is silent.
    pub sound: Option<Encoded>,
    /// The finished parts by their number.
    pub parts: BTreeMap<Quality, BTreeMap<u32, Encoded>>,
    pub versions: BTreeMap<VersionNumber, Version>,
}

impl Processing {
    /// Every chunk that the finished jobs have made, published or not.
    pub fn chunks(&self) -> impl Iterator<Item = ChunkId> {
        let planned = match &self.progress {
            Progress::Unplanned | Progress::Refused(_) => None,
            Progress::Planned(planned) => Some(planned),
        };
        planned.into_iter().flat_map(|planned| {
            let parts = planned.parts.values().flat_map(BTreeMap::values);
            planned.sound.iter().chain(parts).flat_map(Encoded::chunks)
        })
    }
}

impl Encoded {
    fn chunks(&self) -> impl Iterator<Item = ChunkId> {
        let segments = self.segments.iter().map(|segment| segment.chunk);
        iter::once(self.init).chain(segments)
    }
}

/// What viewers can play. It never changes once it is published, and neither do the finished parts
/// that it stands for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Version {
    pub qualities: BTreeSet<Quality>,
    pub has_sound: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedJob {
    pub job: Job,
    pub reason: String,
}
