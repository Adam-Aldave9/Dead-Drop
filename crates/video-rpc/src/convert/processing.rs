use std::num::NonZeroU32;

use bytes::Bytes;
use video_types::{
    Encoded, FailedJob, FrameRate, Job, JobId, ObjectId, Part, Plan, Planned, Processing, Progress,
    Quality, Rendition, Segment, Task, Timing, ToolVersion, Version, VersionNumber,
};

use super::{array, bytes, chunk_id};
use crate::{
    Malformed,
    proto::{self, job, processing},
};

pub(super) fn job_id(id: &Bytes) -> Result<JobId, Malformed> {
    array(id).map(JobId::from_bytes)
}

fn object_id(id: &Bytes) -> Result<ObjectId, Malformed> {
    array(id).map(ObjectId::from_bytes)
}

pub(super) fn quality(short_side: u32) -> Result<Quality, Malformed> {
    let short_side = u16::try_from(short_side).map_err(|_| Malformed::OutOfRange("quality"))?;
    Ok(Quality::new(short_side))
}

fn non_zero(number: u32, name: &'static str) -> Result<NonZeroU32, Malformed> {
    NonZeroU32::new(number).ok_or(Malformed::OutOfRange(name))
}

impl From<&Processing> for proto::Processing {
    fn from(processing: &Processing) -> Self {
        Self {
            progress: Some(match &processing.progress {
                Progress::Unplanned => processing::Progress::Unplanned(proto::Unplanned {}),
                Progress::Refused(reason) => processing::Progress::Refused(reason.clone()),
                Progress::Planned(planned) => processing::Progress::Planned(planned.into()),
            }),
            failed: processing.failed.values().map(Into::into).collect(),
        }
    }
}

impl TryFrom<proto::Processing> for Processing {
    type Error = Malformed;

    fn try_from(processing: proto::Processing) -> Result<Self, Malformed> {
        let progress = processing.progress.ok_or(Malformed::Missing("progress"))?;
        let failed = processing.failed.into_iter().map(|failed| {
            let failed = FailedJob::try_from(failed)?;
            Ok((failed.job.id, failed))
        });
        Ok(Self {
            progress: match progress {
                processing::Progress::Unplanned(proto::Unplanned {}) => Progress::Unplanned,
                processing::Progress::Refused(reason) => Progress::Refused(reason),
                processing::Progress::Planned(planned) => Progress::Planned(planned.try_into()?),
            },
            failed: failed.collect::<Result<_, Malformed>>()?,
        })
    }
}

impl From<&Planned> for proto::Planned {
    fn from(planned: &Planned) -> Self {
        let parts = planned.parts.iter().flat_map(|(quality, parts)| {
            parts.iter().map(|(number, encoded)| proto::FinishedPart {
                quality: quality.short_side().into(),
                number: *number,
                encoded: Some(encoded.into()),
            })
        });
        let versions = planned.versions.iter();
        let versions = versions.map(|(number, version)| proto::Version {
            number: number.get(),
            qualities: version
                .qualities
                .iter()
                .map(|quality| quality.short_side().into())
                .collect(),
            has_sound: version.has_sound,
        });
        Self {
            plan: Some((&planned.plan).into()),
            sound: planned.sound.as_ref().map(Into::into),
            parts: parts.collect(),
            versions: versions.collect(),
        }
    }
}

impl TryFrom<proto::Planned> for Planned {
    type Error = Malformed;

    fn try_from(planned: proto::Planned) -> Result<Self, Malformed> {
        let plan = planned.plan.ok_or(Malformed::Missing("plan"))?;
        let mut read = Self {
            plan: plan.try_into()?,
            sound: planned.sound.map(Encoded::try_from).transpose()?,
            parts: Default::default(),
            versions: Default::default(),
        };
        for part in planned.parts {
            let encoded = part.encoded.ok_or(Malformed::Missing("encoded"))?;
            let parts = read.parts.entry(quality(part.quality)?).or_default();
            parts.insert(part.number, encoded.try_into()?);
        }
        for version in planned.versions {
            let qualities = version.qualities.into_iter().map(quality);
            let number = VersionNumber::new(version.number);
            let version = Version {
                qualities: qualities.collect::<Result<_, _>>()?,
                has_sound: version.has_sound,
            };
            read.versions.insert(number, version);
        }
        Ok(read)
    }
}

impl From<&Plan> for proto::Plan {
    fn from(plan: &Plan) -> Self {
        let renditions = plan.renditions.iter();
        Self {
            timing: Some(plan.timing.into()),
            frames: plan.frames.get(),
            segments_per_part: plan.segments_per_part.get(),
            renditions: renditions
                .map(|(quality, rendition)| rendition_to_proto(*quality, *rendition))
                .collect(),
            sound_bitrate: plan.sound_bitrate,
        }
    }
}

impl TryFrom<proto::Plan> for Plan {
    type Error = Malformed;

    fn try_from(plan: proto::Plan) -> Result<Self, Malformed> {
        let renditions = plan.renditions.into_iter().map(rendition_from_proto);
        Ok(Self {
            timing: timing(plan.timing)?,
            frames: non_zero(plan.frames, "frames")?,
            segments_per_part: non_zero(plan.segments_per_part, "segments_per_part")?,
            renditions: renditions.collect::<Result<_, _>>()?,
            sound_bitrate: plan.sound_bitrate,
        })
    }
}

fn rendition_to_proto(quality: Quality, rendition: Rendition) -> proto::Rendition {
    let Rendition {
        width,
        height,
        max_bitrate,
    } = rendition;
    proto::Rendition {
        quality: quality.short_side().into(),
        width,
        height,
        max_bitrate,
    }
}

fn rendition_from_proto(rendition: proto::Rendition) -> Result<(Quality, Rendition), Malformed> {
    let proto::Rendition {
        quality: short_side,
        width,
        height,
        max_bitrate,
    } = rendition;
    let rendition = Rendition {
        width,
        height,
        max_bitrate,
    };
    Ok((quality(short_side)?, rendition))
}

impl From<Timing> for proto::Timing {
    fn from(timing: Timing) -> Self {
        let frame_rate = match timing.frame_rate {
            FrameRate::Fps23_976 => proto::FrameRate::FrameRate23976,
            FrameRate::Fps24 => proto::FrameRate::FrameRate24,
            FrameRate::Fps25 => proto::FrameRate::FrameRate25,
            FrameRate::Fps29_97 => proto::FrameRate::FrameRate2997,
            FrameRate::Fps30 => proto::FrameRate::FrameRate30,
        };
        Self {
            origin_micros: timing.origin_micros,
            frame_rate: frame_rate.into(),
            frames_per_keyframe: timing.frames_per_keyframe.get(),
            keyframes_per_segment: timing.keyframes_per_segment.get(),
        }
    }
}

fn timing(timing: Option<proto::Timing>) -> Result<Timing, Malformed> {
    let timing = timing.ok_or(Malformed::Missing("timing"))?;
    let frame_rate = match timing.frame_rate() {
        proto::FrameRate::FrameRate23976 => FrameRate::Fps23_976,
        proto::FrameRate::FrameRate24 => FrameRate::Fps24,
        proto::FrameRate::FrameRate25 => FrameRate::Fps25,
        proto::FrameRate::FrameRate2997 => FrameRate::Fps29_97,
        proto::FrameRate::FrameRate30 => FrameRate::Fps30,
        proto::FrameRate::Unspecified => return Err(Malformed::Missing("frame_rate")),
    };
    Ok(Timing {
        origin_micros: timing.origin_micros,
        frame_rate,
        frames_per_keyframe: non_zero(timing.frames_per_keyframe, "frames_per_keyframe")?,
        keyframes_per_segment: non_zero(timing.keyframes_per_segment, "keyframes_per_segment")?,
    })
}

impl From<&Encoded> for proto::Encoded {
    fn from(encoded: &Encoded) -> Self {
        let segments = encoded.segments.iter().map(|segment| proto::Segment {
            chunk: bytes(segment.chunk.as_bytes()),
            size: segment.size,
            duration_micros: segment.duration_micros,
        });
        Self {
            init: bytes(encoded.init.as_bytes()),
            codec: encoded.codec.clone(),
            segments: segments.collect(),
        }
    }
}

impl TryFrom<proto::Encoded> for Encoded {
    type Error = Malformed;

    fn try_from(encoded: proto::Encoded) -> Result<Self, Malformed> {
        let segments = encoded.segments.into_iter().map(|segment| {
            Ok(Segment {
                chunk: chunk_id(&segment.chunk)?,
                size: segment.size,
                duration_micros: segment.duration_micros,
            })
        });
        Ok(Self {
            init: chunk_id(&encoded.init)?,
            codec: encoded.codec,
            segments: segments.collect::<Result<_, Malformed>>()?,
        })
    }
}

impl From<&FailedJob> for proto::FailedJob {
    fn from(failed: &FailedJob) -> Self {
        Self {
            job: Some((&failed.job).into()),
            reason: failed.reason.clone(),
        }
    }
}

impl TryFrom<proto::FailedJob> for FailedJob {
    type Error = Malformed;

    fn try_from(failed: proto::FailedJob) -> Result<Self, Malformed> {
        Ok(Self {
            job: failed.job.ok_or(Malformed::Missing("job"))?.try_into()?,
            reason: failed.reason,
        })
    }
}

impl From<&Job> for proto::Job {
    fn from(job: &Job) -> Self {
        let task = match job.task {
            Task::Probe => job::Task::Probe(proto::Probe {}),
            Task::Sound { timing, bitrate } => job::Task::Sound(proto::SoundTask {
                timing: Some(timing.into()),
                bitrate,
            }),
            Task::Part {
                quality,
                rendition,
                timing,
                part,
            } => {
                let Part {
                    number,
                    first_frame,
                    frames,
                    is_last,
                } = part;
                job::Task::Part(proto::PartTask {
                    rendition: Some(rendition_to_proto(quality, rendition)),
                    timing: Some(timing.into()),
                    number,
                    first_frame,
                    frames,
                    is_last,
                })
            }
        };
        Self {
            id: bytes(job.id.as_bytes()),
            original: bytes(job.original.as_bytes()),
            tool: job.tool.as_str().into(),
            task: Some(task),
        }
    }
}

impl TryFrom<proto::Job> for Job {
    type Error = Malformed;

    fn try_from(job: proto::Job) -> Result<Self, Malformed> {
        let task = match job.task.ok_or(Malformed::Missing("task"))? {
            job::Task::Probe(proto::Probe {}) => Task::Probe,
            job::Task::Sound(sound) => Task::Sound {
                timing: timing(sound.timing)?,
                bitrate: sound.bitrate,
            },
            job::Task::Part(task) => {
                let rendition = task.rendition.ok_or(Malformed::Missing("rendition"))?;
                let (quality, rendition) = rendition_from_proto(rendition)?;
                Task::Part {
                    quality,
                    rendition,
                    timing: timing(task.timing)?,
                    part: Part {
                        number: task.number,
                        first_frame: task.first_frame,
                        frames: task.frames,
                        is_last: task.is_last,
                    },
                }
            }
        };
        Ok(Self {
            id: job_id(&job.id)?,
            original: object_id(&job.original)?,
            tool: ToolVersion::new(job.tool),
            task,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use video_types::ChunkId;

    use super::*;

    fn number(number: u32) -> NonZeroU32 {
        NonZeroU32::new(number).unwrap()
    }

    fn encoded(number: u8) -> Encoded {
        Encoded {
            init: ChunkId::from_bytes([number; 32]),
            codec: format!("codec {number}"),
            segments: (1..4)
                .map(|segment| Segment {
                    chunk: ChunkId::from_bytes([number + segment; 32]),
                    size: segment.into(),
                    duration_micros: u32::MAX,
                })
                .collect(),
        }
    }

    fn plan(frame_rate: FrameRate, sound_bitrate: Option<u32>) -> Plan {
        let rendition = |width, height, max_bitrate| Rendition {
            width,
            height,
            max_bitrate,
        };
        Plan {
            timing: Timing {
                origin_micros: -1,
                frame_rate,
                frames_per_keyframe: number(2),
                keyframes_per_segment: number(3),
            },
            frames: number(40),
            segments_per_part: number(5),
            renditions: BTreeMap::from([
                (Quality::new(360), rendition(6, 7, 8)),
                (Quality::new(u16::MAX), rendition(9, 10, 11)),
            ]),
            sound_bitrate,
        }
    }

    fn planned(frame_rate: FrameRate) -> Processing {
        let plan = plan(frame_rate, Some(12));
        let mut jobs = plan.jobs(ObjectId::from_bytes([1; 32]), &ToolVersion::new("tool"));
        jobs.push(Job::new(
            ObjectId::from_bytes([2; 32]),
            ToolVersion::current(),
            Task::Probe,
        ));
        let failed = jobs.into_iter().map(|job| {
            let reason = format!("{:?} failed", job.id);
            (job.id, FailedJob { job, reason })
        });
        let version = |qualities: &[u16], has_sound| Version {
            qualities: qualities.iter().copied().map(Quality::new).collect(),
            has_sound,
        };
        let parts = BTreeMap::from([(0, encoded(10)), (1, encoded(20))]);
        Processing {
            progress: Progress::Planned(Planned {
                plan: plan.clone(),
                sound: Some(encoded(30)),
                parts: BTreeMap::from([
                    (Quality::new(360), parts),
                    (Quality::new(u16::MAX), BTreeMap::from([(1, encoded(40))])),
                ]),
                versions: BTreeMap::from([
                    (VersionNumber::new(1), version(&[360], false)),
                    (VersionNumber::new(2), version(&[360, u16::MAX], true)),
                ]),
            }),
            failed: failed.collect(),
        }
    }

    #[test]
    fn a_record_survives_the_trip() {
        let with = |progress| Processing {
            progress,
            failed: BTreeMap::new(),
        };
        let silent = Planned {
            plan: plan(FrameRate::Fps30, None),
            sound: None,
            parts: BTreeMap::new(),
            versions: BTreeMap::new(),
        };
        let mut records = vec![
            with(Progress::Unplanned),
            with(Progress::Refused("no index".into())),
            with(Progress::Planned(silent)),
        ];
        records.extend(FrameRate::ALL.map(planned));
        for record in records {
            let sent = proto::Processing::from(&record);
            assert_eq!(Processing::try_from(sent).unwrap(), record);
        }
    }

    #[test]
    fn a_plan_that_would_divide_by_zero_is_refused() {
        let sent = || proto::Plan::from(&plan(FrameRate::Fps24, None));
        assert!(Plan::try_from(sent()).is_ok());
        let no_part = proto::Plan {
            segments_per_part: 0,
            ..sent()
        };
        let mut no_segment = sent();
        no_segment.timing.as_mut().unwrap().keyframes_per_segment = 0;
        for (plan, name) in [
            (no_part, "segments_per_part"),
            (no_segment, "keyframes_per_segment"),
        ] {
            assert_eq!(Plan::try_from(plan), Err(Malformed::OutOfRange(name)));
        }
    }
}
