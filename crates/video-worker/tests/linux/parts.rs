//! Whether every picture of the parts is the one that the original shows at that time.

use std::{path::Path, sync::Arc};

use tokio::task::JoinSet;
use video_env::Env;
use video_types::{Job, Object, Part, Plan, Task, Timing, ToolVersion};
use video_worker::{EncodedFiles, Ffmpeg, MediaTools, ToolOutput};

use super::{
    Stored,
    clips::{self, Clip},
    make,
};

#[derive(PartialEq)]
struct Encoded {
    task: Task,
    codec: String,
    init: Vec<u8>,
    segments: Vec<(Vec<u8>, u32)>,
}

fn read(path: &Path) -> Vec<u8> {
    let file = Env::real().disk.open(path).unwrap();
    let mut data = vec![0; file.size().unwrap() as usize];
    file.read_at(0, &mut data).unwrap();
    data
}

/// Runs every job of the plan, one after the other.
async fn process(file: &[u8]) -> (Plan, Vec<Encoded>) {
    let (stored, original) = Stored::with(file);
    let ffmpeg = Ffmpeg::open(Env::real(), Arc::new(stored)).await.unwrap();
    let ToolOutput::Planned(plan) = run(
        &ffmpeg,
        &Job::new(original.id(), ToolVersion::current(), Task::Probe),
        &original,
    )
    .await
    .0
    else {
        panic!("not planned");
    };
    let mut all = Vec::new();
    for job in plan.jobs(original.id(), ffmpeg.version()) {
        let (output, folder) = run(&ffmpeg, &job, &original).await;
        let ToolOutput::Encoded(files) = output else {
            panic!("{output:?}");
        };
        let EncodedFiles {
            init,
            codec,
            segments,
        } = files;
        let segments = segments.iter();
        let segments = segments.map(|it| (read(&it.path), it.duration_micros));
        all.push(Encoded {
            task: job.task,
            codec,
            init: read(&init),
            segments: segments.collect(),
        });
        drop(folder);
    }
    (plan, all)
}

async fn run(ffmpeg: &Ffmpeg, job: &Job, original: &Object) -> (ToolOutput, tempfile::TempDir) {
    let folder = tempfile::tempdir().unwrap();
    let output = ffmpeg.run(job, original, folder.path()).await.unwrap();
    (output, folder)
}

impl Encoded {
    fn write(&self, path: &Path) {
        let mut joined = self.init.clone();
        for (segment, _) in &self.segments {
            joined.extend(segment);
        }
        let file = Env::real().disk.create_new(path).unwrap();
        file.write_at(0, &joined).unwrap();
    }

    /// Where each segment begins, as a player reads it.
    fn starts(&self) -> Vec<i64> {
        // Behind the version, and in `mdhd` also behind two dates.
        let scale = after(&self.init, b"mdhd")[12..16].try_into().unwrap();
        let scale = i64::from(u32::from_be_bytes(scale));
        let segments = self.segments.iter();
        let times = segments.map(|(data, _)| after(data, b"tfdt")[4..12].try_into().unwrap());
        times
            .map(|time| i64::from_be_bytes(time) * 1_000_000 / scale)
            .collect()
    }

    fn assert_no_gaps(&self, start: i64) {
        let mut expected = start;
        for (found, (_, duration)) in self.starts().into_iter().zip(&self.segments) {
            assert!((found - expected).abs() <= 20, "{found} is not {expected}");
            expected += i64::from(*duration);
        }
    }
}

fn after<'a>(data: &'a [u8], name: &[u8; 4]) -> &'a [u8] {
    let start = data.windows(4).position(|it| it == name).unwrap();
    &data[start + 4..]
}

fn time_of(frame: f64, timing: &Timing) -> f64 {
    let (frames, seconds) = timing.frame_rate.fraction();
    frame * 1e6 * f64::from(seconds) / f64::from(frames)
}

fn check_pictures(clip: &Clip, timing: &Timing, part: &Part, encoded: &Encoded, folder: &Path) {
    let name = format!("{}, part {}", clip.name, part.number);
    let path = folder.join(format!("{}_{}.mp4", clip.name, part.number));
    encoded.write(&path);
    let numbers = clips::numbers(&path);
    if part.is_last {
        let planned = i64::from(part.frames);
        assert!((numbers.len() as i64 - planned).abs() <= 1, "{name}");
    } else {
        assert_eq!(numbers.len(), part.frames as usize, "{name}");
        assert_eq!(encoded.segments.len(), 5, "{name}");
    }
    let wrong = numbers
        .iter()
        .zip(part.first_frame..)
        .filter(|(number, frame)| {
            // The nearest picture counts, and the later one if two are equally near.
            let middle = time_of(f64::from(*frame) + 0.5, timing).round() as i64 - 100;
            clip.shown_at(timing.origin_micros + middle) != **number
        });
    assert_eq!(wrong.count(), 0, "{name}");
    encoded.assert_no_gaps(time_of(f64::from(part.first_frame), timing).round() as i64);
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn no_picture_is_wrong() {
    let folder = Arc::new(tempfile::tempdir().unwrap());
    let mut clips = JoinSet::new();
    for make_clip in clips::ALL {
        let folder = Arc::clone(&folder);
        clips.spawn(async move {
            let made = Arc::clone(&folder);
            let env = Env::real();
            let clip = env.blocking(move || make_clip(made.path())).await.unwrap();
            let (plan, all) = process(&clip.file).await;
            assert_eq!(all.len() as u64, plan.job_count());
            let mut inits = Vec::new();
            for encoded in &all {
                match &encoded.task {
                    Task::Probe => panic!("planned twice"),
                    Task::Sound { .. } => {
                        assert_eq!(encoded.codec, "mp4a.40.2");
                        encoded.assert_no_gaps(0);
                    }
                    Task::Part { timing, part, .. } => {
                        check_pictures(&clip, timing, part, encoded, folder.path());
                        inits.push((&encoded.init, &encoded.codec));
                    }
                }
            }
            inits.dedup();
            // The colors are part of it, and its first part begins with others.
            let expected = if clip.name == "new_colors.mp4" { 2 } else { 1 };
            assert_eq!(inits.len(), expected, "{}", clip.name);
            assert_eq!(inits[0].1, "avc1.4d400d", "{}", clip.name);
        });
    }
    while let Some(done) = clips.join_next().await {
        done.unwrap();
    }
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn the_sound_comes_when_the_original_plays_it() {
    let folder = tempfile::tempdir().unwrap();
    let picture = "-f lavfi -i color=s=64x64:r=30:d=20";
    // Silent, except for a tenth of a second every 5 seconds.
    let sound = "-f lavfi -i sine=f=1000:r=48000:d=20,asetnsamples=48,\
                 volume='lt(mod(t,5),0.1)':eval=frame";
    let codecs = "-c:v libx264 -preset ultrafast -pix_fmt yuv420p -c:a aac";
    for (name, delay, late) in [
        ("on_time.mp4", "", 0),
        ("late.mp4", "-itsoffset 2.5", 2_500),
    ] {
        let arguments = format!("{picture} {delay} {sound} {codecs}");
        let file = make(folder.path(), name, &arguments);
        let original = clips::loud_moments(&folder.path().join(name));
        let (_, all) = process(&file).await;
        let encoded = all.iter().find(|it| matches!(it.task, Task::Sound { .. }));
        let path = folder.path().join(format!("sound_of_{name}"));
        encoded.unwrap().write(&path);
        let begins = clips::loud_moments(&path);
        println!("{name}: {begins:?}, original: {original:?}");
        assert_eq!(begins.len(), 4);
        let times = begins.iter().zip([0, 5_000, 10_000, 15_000]);
        for (index, (begin, expected)) in times.enumerate() {
            // The first 10 ms are almost silent, because the frame before zero is missing.
            let allowed = if index == 0 { 12 } else { 2 };
            let difference = (begin - expected - late).abs();
            assert!(difference <= allowed, "{name}: {begins:?}");
        }
    }
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn a_short_rest_is_in_the_last_part() {
    let folder = tempfile::tempdir().unwrap();
    let arguments = "-f lavfi -i testsrc2=s=160x90:r=30:d=31 -c:v libx264 -pix_fmt yuv420p";
    let (plan, all) = process(&make(folder.path(), "rest.mp4", arguments)).await;
    assert_eq!((plan.frames.get(), all.len()), (900, 1));
    let durations = all[0].segments.iter().map(|(_, duration)| *duration);
    let durations: Vec<_> = durations.collect();
    let full = 6_000_000;
    assert_eq!(durations, [full, full, full, full, full, 1_000_000]);
    all[0].assert_no_gaps(0);
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn a_picture_keeps_its_shape() {
    let folder = tempfile::tempdir().unwrap();
    for (name, size, pixels, stored) in [
        (
            "wide.mp4",
            "720x576",
            "64/45",
            ["450,360,64:45", "720,576,64:45"],
        ),
        (
            "square.mp4",
            "854x480",
            "1",
            ["640,360,1281:1280", "854,480,1:1"],
        ),
    ] {
        let source = format!("-f lavfi -i testsrc2=s={size}:r=30:d=0.5,setsar={pixels}");
        let arguments = format!("{source} -c:v libx264 -pix_fmt yuv420p");
        let (_, all) = process(&make(folder.path(), name, &arguments)).await;
        assert_eq!(all.len(), 2, "{name}");
        for (index, (encoded, stored)) in all.iter().zip(stored).enumerate() {
            let path = folder.path().join(format!("{index}_{name}"));
            encoded.write(&path);
            assert_eq!(clips::shape(&path), stored, "{name}");
        }
    }
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn a_file_that_ends_too_early_fails() {
    let folder = tempfile::tempdir().unwrap();
    let source = "-f lavfi -i testsrc2=s=160x90:r=30:d=65 -c:v libx264 -pix_fmt yuv420p";
    let arguments = format!("{source} -movflags +faststart");
    let file = make(folder.path(), "whole.mp4", &arguments);
    // The index is at the start, so the probe notices nothing.
    let (stored, original) = Stored::with(&file[..file.len() * 2 / 3]);
    let ffmpeg = Ffmpeg::open(Env::real(), Arc::new(stored)).await.unwrap();
    let (output, _) = run(
        &ffmpeg,
        &Job::new(original.id(), ToolVersion::current(), Task::Probe),
        &original,
    )
    .await;
    let ToolOutput::Planned(plan) = output else {
        panic!("{output:?}");
    };
    let mut results = Vec::new();
    for job in plan.jobs(original.id(), ffmpeg.version()) {
        let out = tempfile::tempdir().unwrap();
        let result = ffmpeg.run(&job, &original, out.path()).await;
        results.push(result.map(|_| ()).map_err(|error| error.to_string()));
    }
    println!("{results:?}");
    assert_eq!(results[0], Ok(()));
    let short = results[1].as_ref().unwrap_err();
    assert!(short.ends_with("frames instead of 900"), "{short}");
    assert!(results[2].is_err());
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn every_attempt_makes_the_same_bytes() {
    let folder = tempfile::tempdir().unwrap();
    // The noise keeps both sizes at their bitrate limit. Only there can the threads of x264 make a
    // difference.
    let picture = "-f lavfi -i testsrc2=s=1280x720:r=30:d=10,noise=alls=30:allf=t";
    let sound = "-f lavfi -i anoisesrc=r=48000:d=10";
    let codecs = "-c:v libx264 -preset ultrafast -pix_fmt yuv420p -c:a aac";
    let file = make(
        folder.path(),
        "noise.mp4",
        &format!("{picture} {sound} {codecs}"),
    );
    let ((_, first), (_, second), (_, third), (_, fourth)) = tokio::join!(
        process(&file),
        process(&file),
        process(&file),
        process(&file)
    );
    assert_eq!(first.len(), 3);
    for encoded in &first {
        if let Task::Part { rendition, .. } = &encoded.task {
            let bytes = encoded.segments.iter().map(|(data, _)| data.len());
            let bitrate = bytes.sum::<usize>() * 8 / 10;
            assert!(
                bitrate > rendition.max_bitrate as usize * 9 / 10,
                "{bitrate}"
            );
        }
    }
    for again in [second, third, fourth] {
        let pairs = first.iter().zip(&again);
        let different = pairs.filter(|(first, again)| first != again);
        let different: Vec<_> = different.map(|(first, _)| &first.task).collect();
        assert!(different.is_empty(), "{different:?}");
    }
}
