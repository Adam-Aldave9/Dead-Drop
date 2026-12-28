#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
};

use proptest::prelude::*;
use serde_json::json;
use video_types::{
    ChunkId, Encoded, FailedJob, FrameRate, Job, JobId, ObjectId, Part, Plan, Planned, Processing,
    Progress, Quality, Rendition, Segment, Task, Timing, ToolVersion, Version, VersionNumber,
};

const SMALL: Quality = Quality::new(360);
const LARGE: Quality = Quality::new(720);

fn number(number: u32) -> NonZeroU32 {
    NonZeroU32::new(number).unwrap()
}

fn plan(frames: u32) -> Plan {
    let rendition = |width, height, max_bitrate| Rendition {
        width,
        height,
        max_bitrate,
    };
    Plan {
        timing: Timing {
            origin_micros: -21_000,
            frame_rate: FrameRate::Fps29_97,
            frames_per_keyframe: number(60),
            keyframes_per_segment: number(3),
        },
        frames: number(frames),
        segments_per_part: number(5),
        renditions: BTreeMap::from([
            (SMALL, rendition(640, 360, 700_000)),
            (LARGE, rendition(1280, 720, 2_800_000)),
        ]),
        sound_bitrate: Some(128_000),
    }
}

fn original() -> ObjectId {
    ObjectId::from_bytes([1; 32])
}

fn tool() -> ToolVersion {
    ToolVersion::new("fake 1")
}

fn id(task: Task) -> JobId {
    Job::new(original(), tool(), task).id
}

proptest! {
    #[test]
    fn the_parts_cover_every_frame_exactly_once(
        frames in prop_oneof![1..5_000_u32, u32::MAX - 5_000..=u32::MAX],
        keyframe in 1_000..100_000_u32,
        keyframes in 1..100_u32,
        segments in 1..100_u32,
    ) {
        let mut plan = plan(frames);
        plan.timing.frames_per_keyframe = number(keyframe);
        plan.timing.keyframes_per_segment = number(keyframes);
        plan.segments_per_part = number(segments);
        let parts: Vec<Part> = plan.parts().collect();
        let mut next = 0;
        for (index, part) in parts.iter().enumerate() {
            prop_assert_eq!(part.number as usize, index);
            prop_assert_eq!(part.first_frame, next);
            prop_assert!(part.frames > 0);
            prop_assert_eq!(part.is_last, index + 1 == parts.len());
            if !part.is_last {
                prop_assert_eq!(part.frames, keyframe * keyframes * segments);
            }
            next += part.frames;
        }
        prop_assert_eq!(next, frames);
        prop_assert_eq!(parts.len(), plan.part_count() as usize);
    }

    #[test]
    fn only_the_usual_way_to_write_a_quality_is_read(short_side: u16, other in ".{0,6}") {
        let quality = Quality::new(short_side);
        prop_assert_eq!(quality.to_string().parse(), Ok(quality));
        for text in [format!("0{quality}"), format!("+{quality}"), short_side.to_string(), other] {
            let read = text.parse::<Quality>();
            prop_assert!(read.is_err() || read.unwrap().to_string() == text);
        }
    }
}

#[test]
fn a_plan_has_one_job_for_the_sound_and_one_for_each_part_of_each_size() {
    let mut plan = plan(1_801);
    let jobs = plan.jobs(original(), &tool());
    let tasks: Vec<_> = jobs
        .iter()
        .map(|job| match &job.task {
            Task::Probe => panic!("the first job is done"),
            Task::Sound { .. } => None,
            Task::Part { quality, part, .. } => Some((*quality, part.number)),
        })
        .collect();
    let parts = |quality| [0, 1, 2].map(|number| Some((quality, number)));
    assert_eq!(tasks, [&[None][..], &parts(SMALL), &parts(LARGE)].concat());
    let ids: BTreeSet<_> = jobs.iter().map(|job| job.id).collect();
    assert_eq!(ids.len(), jobs.len());
    assert_eq!(plan.jobs(original(), &tool()), jobs);

    plan.sound_bitrate = None;
    assert_eq!(plan.jobs(original(), &tool()), jobs[1..]);
}

#[test]
fn an_hour_of_video_makes_242_jobs_with_the_first_one() {
    let hour = plan(30 * 60 * 60);
    assert_eq!(hour.jobs(original(), &tool()).len() + 1, 242);
}

#[test]
fn the_id_of_a_job_depends_on_everything_that_it_uses() {
    type Change = fn(&mut Quality, &mut Rendition, &mut Timing, &mut Part);
    let changes: [Change; 12] = [
        |_, _, _, _| {},
        |quality, _, _, _| *quality = Quality::new(361),
        |_, rendition, _, _| rendition.width += 1,
        |_, rendition, _, _| rendition.height += 1,
        |_, rendition, _, _| rendition.max_bitrate += 1,
        |_, _, timing, _| timing.origin_micros += 1,
        |_, _, timing, _| timing.frame_rate = FrameRate::Fps30,
        |_, _, timing, _| timing.frames_per_keyframe = number(61),
        |_, _, timing, _| timing.keyframes_per_segment = number(4),
        |_, _, _, part| part.first_frame += 1,
        |_, _, _, part| part.frames += 1,
        |_, _, _, part| part.is_last = true,
    ];
    let plan = plan(1_800);
    let mut ids: BTreeSet<JobId> = changes
        .iter()
        .map(|change| {
            let (mut quality, mut rendition) = (SMALL, plan.renditions[&SMALL]);
            let (mut timing, mut part) = (plan.timing, plan.parts().next().unwrap());
            change(&mut quality, &mut rendition, &mut timing, &mut part);
            id(Task::Part {
                quality,
                rendition,
                timing,
                part,
            })
        })
        .collect();
    let sound = |bitrate| Task::Sound {
        timing: plan.timing,
        bitrate,
    };
    let other_original = ObjectId::from_bytes([2; 32]);
    let others = [
        id(Task::Probe),
        id(sound(128_000)),
        id(sound(96_000)),
        Job::new(other_original, tool(), Task::Probe).id,
        Job::new(original(), ToolVersion::current(), Task::Probe).id,
    ];
    ids.extend(others);
    assert_eq!(ids.len(), changes.len() + others.len());
}

/// Snapshots store it like this.
#[test]
fn a_record_survives_json() {
    let chunk = |byte| ChunkId::from_bytes([byte; 32]);
    let encoded = |byte| Encoded {
        init: chunk(byte),
        codec: "avc1.4d401e".into(),
        segments: vec![Segment {
            chunk: chunk(byte + 1),
            size: 5,
            duration_micros: 6_006_000,
        }],
    };
    let job = Job::new(original(), tool(), Task::Probe);
    let failed = FailedJob {
        job: job.clone(),
        reason: "no \"index\"".into(),
    };
    let version = Version {
        qualities: BTreeSet::from([SMALL]),
        has_sound: true,
    };
    let record = Processing {
        progress: Progress::Planned(Planned {
            plan: plan(1),
            sound: Some(encoded(1)),
            parts: BTreeMap::from([(SMALL, BTreeMap::from([(0, encoded(3))]))]),
            versions: BTreeMap::from([(VersionNumber::new(1), version)]),
        }),
        failed: BTreeMap::from([(job.id, failed)]),
    };
    let encoded = |byte: u8| {
        json!({
            "init": chunk(byte),
            "codec": "avc1.4d401e",
            "segments": [{"chunk": chunk(byte + 1), "size": 5, "duration_micros": 6_006_000}],
        })
    };
    let json = json!({
        "progress": {
            "planned": {
                "plan": {
                    "timing": {
                        "origin_micros": -21_000,
                        "frame_rate": "30000/1001",
                        "frames_per_keyframe": 60,
                        "keyframes_per_segment": 3,
                    },
                    "frames": 1,
                    "segments_per_part": 5,
                    "renditions": {
                        "360": {"width": 640, "height": 360, "max_bitrate": 700_000},
                        "720": {"width": 1280, "height": 720, "max_bitrate": 2_800_000},
                    },
                    "sound_bitrate": 128_000,
                },
                "sound": encoded(1),
                "parts": {"360": {"0": encoded(3)}},
                "versions": {"1": {"qualities": [360], "has_sound": true}},
            },
        },
        "failed": {
            job.id.to_string(): {
                "job": {"id": job.id, "original": original(), "tool": "fake 1", "task": "probe"},
                "reason": "no \"index\"",
            },
        },
    });
    assert_eq!(serde_json::to_value(&record).unwrap(), json);
    let text = json.to_string();
    assert_eq!(serde_json::from_str::<Processing>(&text).unwrap(), record);
}
