//! What the probe makes of real files.

use std::{collections::BTreeMap, io, sync::Arc};

use video_env::{BoxFuture, Ended, Env, Program, ProgramLimits, Programs};
use video_types::{FrameRate, Plan, Quality, Rendition};
use video_worker::{Ffmpeg, ToolFailure, ToolOutput};

use super::{Stored, clips, files_in, make};

const PICTURE: &str = "-f lavfi -i testsrc2=s=160x90:r=30:d=5";
const H264: &str = "-c:v libx264 -preset ultrafast -pix_fmt yuv420p";

async fn probe_with(env: Env, stored: Stored, file: &[u8]) -> Result<ToolOutput, ToolFailure> {
    let (_, original) = Stored::with(file);
    let ffmpeg = Ffmpeg::open(env, Arc::new(stored)).await.unwrap();
    let folder = tempfile::tempdir().unwrap();
    let output = ffmpeg.probe(&original, folder.path()).await;
    assert!(files_in(folder.path()).is_empty());
    output
}

async fn probe(file: &[u8]) -> ToolOutput {
    let (stored, _) = Stored::with(file);
    probe_with(Env::real(), stored, file).await.unwrap()
}

async fn planned(file: &[u8]) -> Plan {
    match probe(file).await {
        ToolOutput::Planned(plan) => plan,
        other => panic!("{other:?}"),
    }
}

async fn refused(file: &[u8]) -> String {
    match probe(file).await {
        ToolOutput::Refused(reason) => reason.to_string(),
        other => panic!("{other:?}"),
    }
}

fn sizes(plan: &Plan) -> Vec<(u16, u32, u32)> {
    let sizes = plan.renditions.iter();
    sizes
        .map(|(quality, it)| (quality.short_side(), it.width, it.height))
        .collect()
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn every_clip_gets_the_right_plan() {
    let folder = tempfile::tempdir().unwrap();
    for make_clip in clips::ALL {
        let clip = make_clip(folder.path());
        let (frame_rate, keyframe, frames) = match clip.name {
            "fps_59_94.mp4" => (FrameRate::Fps29_97, 60, 1949),
            "variable_rate.mp4" => (FrameRate::Fps25, 50, 1625),
            // The sound begins before the picture, so there is one more.
            "matroska.mkv" => (FrameRate::Fps30, 60, 1951),
            _ => (FrameRate::Fps30, 60, 1950),
        };
        let plan = planned(&clip.file).await;
        let (facts, timing) = (clip.facts, plan.timing);
        let start = facts.picture_start_micros;
        let origin = facts.sound_start_micros.unwrap_or(start).min(start);
        assert_eq!(timing.origin_micros, origin, "{}", clip.name);
        assert_eq!(timing.frame_rate, frame_rate, "{}", clip.name);
        assert_eq!(timing.frames_per_keyframe.get(), keyframe, "{}", clip.name);
        assert_eq!(timing.keyframes_per_segment.get(), 3, "{}", clip.name);
        assert_eq!(plan.segments_per_part.get(), 5, "{}", clip.name);
        assert_eq!(plan.frames.get(), frames, "{}", clip.name);
        let only = Rendition {
            width: 160,
            height: 90,
            max_bitrate: 700_000,
        };
        let renditions = BTreeMap::from([(Quality::new(90), only)]);
        assert_eq!(plan.renditions, renditions, "{}", clip.name);
        let sound = facts.sound_start_micros.map(|_| 128_000);
        assert_eq!(plan.sound_bitrate, sound, "{}", clip.name);
    }
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn a_large_picture_gets_two_sizes() {
    let folder = tempfile::tempdir().unwrap();
    let large = "-f lavfi -i testsrc2=s=1920x1080:r=30:d=0.2";
    let wide = make(folder.path(), "wide.mp4", &format!("{large} {H264}"));
    let both = [(360, 640, 360), (720, 1280, 720)];
    assert_eq!(sizes(&planned(&wide).await), both);

    let stored = folder.path().join("wide.mp4");
    let turn = format!("-display_rotation 90 -i {} -c copy", stored.display());
    let phone = make(folder.path(), "phone.mov", &turn);
    let both = [(360, 360, 640), (720, 720, 1280)];
    assert_eq!(sizes(&planned(&phone).await), both);
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn the_picture_counts_even_if_the_sound_goes_on() {
    let folder = tempfile::tempdir().unwrap();
    let arguments = format!("{PICTURE} -f lavfi -i sine=d=70 {H264} -c:a aac");
    for name in ["long_sound.mp4", "long_sound.mkv"] {
        let plan = planned(&make(folder.path(), name, &arguments)).await;
        assert!((150..=151).contains(&plan.frames.get()), "{name}: {plan:?}");
        assert_eq!(plan.part_count(), 1, "{name}");
    }
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn a_file_that_cannot_be_processed_is_refused() {
    let folder = tempfile::tempdir().unwrap();
    let make = |name, arguments: &str| make(folder.path(), name, arguments);
    let clip = make("clip.mp4", &format!("{PICTURE} {H264}"));
    let mut unknown = clip.clone();
    for start in 0..unknown.len() - 4 {
        if unknown[start..].starts_with(b"avc1") {
            unknown[start..start + 4].copy_from_slice(b"none");
        }
    }
    let other = "only MP4, MOV, MKV and WebM files can be processed";
    let unreadable = "the file cannot be read: ";
    let days = "-f lavfi -i color=s=16x16:r=1/100:d=50000";
    let live = "-c:v libvpx -live 1";
    for (name, file, reason) in [
        ("avi", make("a.avi", &format!("{PICTURE} {H264}")), other),
        ("ts", make("a.ts", &format!("{PICTURE} {H264}")), other),
        (
            "image",
            make("a.png", "-f lavfi -i testsrc2 -frames:v 1"),
            other,
        ),
        (
            "sound",
            make("a.m4a", "-f lavfi -i sine=d=1 -c:a aac"),
            "the file has no picture",
        ),
        ("codec", unknown, "the picture is stored in an unknown way"),
        (
            "days",
            make("days.mp4", &format!("{days} {H264}")),
            "the video is longer than 12 hours",
        ),
        (
            "live",
            make("live.webm", &format!("{PICTURE} {live}")),
            "the file does not say how long the video is",
        ),
        ("cut", clip[..clip.len() / 2].to_vec(), unreadable),
        ("text", b"This is not a video.".repeat(100), unreadable),
        (
            "script",
            b"ffconcat version 1.0\nfile 'clip.mp4'\n".to_vec(),
            other,
        ),
        (
            "playlist",
            b"#EXTM3U\n#EXTINF:1,\nclip.ts\n#EXT-X-ENDLIST\n".to_vec(),
            unreadable,
        ),
    ] {
        let given = refused(&file).await;
        println!("{name}: {given}");
        assert!(given.starts_with(reason), "{name}: {given}");
        assert!(!given.contains("127.0.0.1"), "{name}: {given}");
    }
}

/// Leaves a program only enough memory to say its version.
struct Cramped(Arc<dyn Programs>);

impl Programs for Cramped {
    fn run(&self, program: Program) -> BoxFuture<'_, io::Result<Ended>> {
        let is_first = program.arguments.iter().any(|it| it == "-version");
        let memory = if is_first {
            program.limits.memory
        } else {
            100 * 1024 * 1024
        };
        let limits = ProgramLimits {
            memory,
            ..program.limits
        };
        self.0.run(Program { limits, ..program })
    }
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn a_failure_that_may_pass_is_not_a_refusal() {
    let folder = tempfile::tempdir().unwrap();
    let clip = make(folder.path(), "clip.mp4", &format!("{PICTURE} {H264}"));
    let lost = probe_with(Env::real(), Stored::default(), &clip).await;
    let reason = lost.unwrap_err().to_string();
    assert!(
        reason.starts_with("the original cannot be read"),
        "{reason}"
    );

    let mut env = Env::real();
    env.programs = Arc::new(Cramped(env.programs));
    let (stored, _) = Stored::with(&clip);
    let cramped = probe_with(env, stored, &clip).await;
    println!("{}", cramped.unwrap_err());
}
