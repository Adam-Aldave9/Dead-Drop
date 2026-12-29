use std::{collections::BTreeMap, num::NonZeroU32, ops::Range, path::Path, time::Duration};

use bytes::Bytes;
use video_env::{BoxFuture, Env};
use video_sim::dice::Dice;
use video_types::{
    ChunkId, Encoded, FrameRate, Job, Object, ObjectId, Plan, Quality, Rendition, Segment, Task,
    Timing, ToolVersion,
};
use video_worker::{EncodedFiles, MediaTools, Reason, SegmentFile, ToolFailure, ToolOutput};

const SMALL: Quality = Quality::new(360);
const LARGE: Quality = Quality::new(720);
const SEGMENTS_PER_PART: u32 = 2;
const PARTS: u32 = 2;
const SEGMENT_MICROS: u32 = 1_000_000;

/// Two parts of 2 seconds in two sizes, and the sound.
fn plan() -> Plan {
    let number = |number| NonZeroU32::new(number).unwrap();
    let rendition = |width, height| Rendition {
        width,
        height,
        max_bitrate: 1_000_000,
    };
    Plan {
        timing: Timing {
            origin_micros: 0,
            frame_rate: FrameRate::Fps25,
            frames_per_keyframe: number(25),
            keyframes_per_segment: number(1),
        },
        frames: number(25 * SEGMENTS_PER_PART * PARTS),
        segments_per_part: number(SEGMENTS_PER_PART),
        renditions: BTreeMap::from([(SMALL, rendition(640, 360)), (LARGE, rendition(1_280, 720))]),
        sound_bitrate: Some(128_000),
    }
}

/// The tools before an update. It leads to [`ToolVersion::current`].
pub fn older() -> ToolVersion {
    ToolVersion::new("older tools")
}

/// The same job for each of the tools.
fn versions_of(job: &Job) -> [Job; 2] {
    [ToolVersion::current(), older()].map(|tool| Job::new(job.original, tool, job.task.clone()))
}

/// What the tools do with a job, each time they get it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fate {
    /// It may still fail now and then.
    Works,
    AlwaysFails,
    IsRefused,
}

/// Decides how each job ends, so that a test knows it in advance.
#[derive(Debug, Clone, Copy)]
pub enum Fates {
    AllWork,
    Drawn { seed: u64 },
}

impl Fates {
    /// The same for all tools.
    pub fn of(self, job: &Job) -> Fate {
        let Self::Drawn { seed } = self else {
            return Fate::Works;
        };
        let [newest, _] = versions_of(job);
        let (id, _) = newest.id.as_bytes().split_first_chunk().unwrap();
        let dice = Dice::new(seed ^ u64::from_le_bytes(*id));
        match (&job.task, dice.number(0..100)) {
            (_, 0..5) => Fate::AlwaysFails,
            (Task::Probe, 5..12) => Fate::IsRefused,
            (Task::Probe | Task::Sound { .. } | Task::Part { .. }, _) => Fate::Works,
        }
    }

    /// Whether the tools can make everything that this file needs.
    pub fn expected(self, original: ObjectId) -> Expected {
        let probe = Job::new(original, ToolVersion::current(), Task::Probe);
        match self.of(&probe) {
            Fate::AlwaysFails => return Expected::NoPlan,
            Fate::IsRefused => return Expected::Refused,
            Fate::Works => {}
        }
        let mut made = Made {
            sound: None,
            qualities: BTreeMap::new(),
        };
        let jobs = plan().jobs(original, &probe.tool);
        for quality in [SMALL, LARGE] {
            let parts = jobs.iter().filter(|job| quality_of(job) == Some(quality));
            let parts: Vec<_> = parts.cloned().collect();
            if parts.iter().all(|job| self.of(job) == Fate::Works) {
                made.qualities.insert(quality, parts);
            }
        }
        let mut sound = jobs.into_iter().filter(|job| quality_of(job).is_none());
        made.sound = sound.next().filter(|job| self.of(job) == Fate::Works);
        Expected::Made(made)
    }
}

pub enum Expected {
    NoPlan,
    Refused,
    Made(Made),
}

/// The jobs whose output the newest version shows in the end.
pub struct Made {
    pub sound: Option<Job>,
    pub qualities: BTreeMap<Quality, Vec<Job>>,
}

fn quality_of(job: &Job) -> Option<Quality> {
    match job.task {
        Task::Probe | Task::Sound { .. } => None,
        Task::Part { quality, .. } => Some(quality),
    }
}

fn init_of(job: &Job) -> Bytes {
    format!("{} init", job.id).into()
}

fn segment_of(job: &Job, number: u32) -> Bytes {
    format!("{} {number} ", job.id).repeat(3).into()
}

/// By their number in the whole track.
fn segments_of(job: &Job) -> Range<u32> {
    match job.task {
        Task::Probe => 0..0,
        Task::Sound { .. } => 0..SEGMENTS_PER_PART * PARTS,
        Task::Part { part, .. } => {
            let first = part.number * SEGMENTS_PER_PART;
            first..first + SEGMENTS_PER_PART
        }
    }
}

/// Whether any of the tools has made this from the job.
pub fn is_made_from(job: &Job, made: &Encoded) -> bool {
    versions_of(job).iter().any(|job| encoded(job) == *made)
}

fn encoded(job: &Job) -> Encoded {
    let segments = segments_of(job).map(|number| {
        let data = segment_of(job, number);
        Segment {
            chunk: ChunkId::of(&data),
            size: data.len() as u32,
            duration_micros: SEGMENT_MICROS,
        }
    });
    Encoded {
        init: ChunkId::of(&init_of(job)),
        codec: "fake".into(),
        segments: segments.collect(),
    }
}

/// Every chunk that the jobs of this file can make with these tools.
pub fn chunks_made_from(original: ObjectId, tools: &[ToolVersion]) -> Vec<ChunkId> {
    let jobs = tools.iter().flat_map(|tool| plan().jobs(original, tool));
    let made = jobs.map(|job| encoded(&job)).flat_map(|encoded| {
        let segments = encoded.segments.into_iter().map(|segment| segment.chunk);
        segments.chain([encoded.init])
    });
    made.collect()
}

/// What a gateway may send for a path that ends like `360p/3.m4s` or `sound/init-0.mp4`.
pub fn bytes_at(original: ObjectId, path: &str) -> [Bytes; 2] {
    let mut names = path.rsplit('/');
    let (file, track) = (names.next().unwrap(), names.next().unwrap());
    let quality = (track != "sound").then(|| track.parse().unwrap());
    let jobs = plan().jobs(original, &ToolVersion::current());
    let mut jobs = jobs.into_iter().filter(|job| quality_of(job) == quality);
    let (name, _) = file.split_once('.').unwrap();
    match name.strip_prefix("init-") {
        Some(part) => {
            let job = jobs.nth(part.parse().unwrap()).unwrap();
            versions_of(&job).map(|job| init_of(&job))
        }
        None => {
            let number = name.parse().unwrap();
            let job = jobs.find(|job| segments_of(job).contains(&number));
            versions_of(&job.unwrap()).map(|job| segment_of(&job, number))
        }
    }
}

/// Makes its output from the ID of the job, so that every worker makes the same.
pub struct FakeTools {
    pub env: Env,
    pub version: ToolVersion,
    pub fates: Fates,
    /// In milliseconds.
    pub takes: Range<u64>,
    /// How many of a hundred runs fail.
    pub failures: u64,
}

impl FakeTools {
    fn number(&self, range: Range<u64>) -> u64 {
        let lot = u64::from_le_bytes(self.env.random_bytes());
        range.start + lot % (range.end - range.start)
    }

    async fn work(&self, job: &Job, folder: &Path) -> Result<ToolOutput, ToolFailure> {
        let takes = Duration::from_millis(self.number(self.takes.clone()));
        self.env.clock.sleep(takes).await;
        let has_failed = self.number(0..100) < self.failures;
        match self.fates.of(job) {
            Fate::Works if !has_failed => {}
            Fate::IsRefused => return Ok(ToolOutput::Refused(Reason::new("not a video"))),
            Fate::Works | Fate::AlwaysFails => return Err(ToolFailure(Reason::new("no luck"))),
        }
        if job.task == Task::Probe {
            return Ok(ToolOutput::Planned(plan()));
        }
        let write = |name: String, data: Bytes| {
            let path = folder.join(name);
            let file = self.env.disk.create_new(&path);
            let written = file.and_then(|file| file.write_at(0, &data));
            written.map_err(|error| ToolFailure(Reason::new(&error.to_string())))?;
            Ok::<_, ToolFailure>(path)
        };
        let segments = segments_of(job).map(|number| {
            let path = write(format!("{number}.m4s"), segment_of(job, number))?;
            Ok(SegmentFile {
                path,
                duration_micros: SEGMENT_MICROS,
            })
        });
        let segments = segments.collect::<Result<_, ToolFailure>>()?;
        Ok(ToolOutput::Encoded(EncodedFiles {
            init: write("init.mp4".into(), init_of(job))?,
            codec: "fake".into(),
            segments,
        }))
    }
}

impl MediaTools for FakeTools {
    fn version(&self) -> &ToolVersion {
        &self.version
    }

    fn run<'a>(
        &'a self,
        job: &'a Job,
        _: &'a Object,
        folder: &'a Path,
    ) -> BoxFuture<'a, Result<ToolOutput, ToolFailure>> {
        Box::pin(self.work(job, folder))
    }
}
