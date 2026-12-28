//! Encodes the sound of an original, or one part of its picture.

use std::{ffi::OsString, io, path::Path};

use video_env::{BoxFuture, JobLost};
use video_types::{Job, Object, Part, Rendition, Task, Timing, ToolVersion};

use crate::{
    Call, CallError, EncodedFiles, Ffmpeg, MediaTools, SegmentFile, Tool, ToolFailure, ToolOutput,
    ffmpeg::with_causes,
};

const INIT: &str = "init.mp4";
const PLAYLIST: &str = "playlist.m3u8";
/// FFmpeg's own encoder makes nothing but AAC-LC.
const SOUND_CODEC: &str = "mp4a.40.2";

#[derive(Debug, thiserror::Error)]
enum EncodeError {
    #[error(transparent)]
    Call(#[from] CallError),
    #[error("cannot read what FFmpeg has made")]
    Unreadable(#[from] io::Error),
    #[error(transparent)]
    JobLost(#[from] JobLost),
    #[error("FFmpeg has made nothing")]
    Empty,
    #[error("cannot understand what FFmpeg has made")]
    Unknown,
    #[error("FFmpeg has made {made} frames instead of {planned}")]
    FrameCount { made: u32, planned: u32 },
}

impl From<EncodeError> for ToolFailure {
    fn from(error: EncodeError) -> Self {
        Self(with_causes(&error))
    }
}

impl MediaTools for Ffmpeg {
    fn version(&self) -> &ToolVersion {
        &self.version
    }

    fn run<'a>(
        &'a self,
        job: &'a Job,
        original: &'a Object,
        folder: &'a Path,
    ) -> BoxFuture<'a, Result<ToolOutput, ToolFailure>> {
        Box::pin(async move {
            let encoded = match job.task {
                Task::Probe => return self.probe(original, folder).await,
                Task::Sound { timing, bitrate } => {
                    self.encode_sound(timing, bitrate, original, folder).await
                }
                Task::Part {
                    quality: _,
                    rendition,
                    timing,
                    part,
                } => {
                    self.encode_part(rendition, timing, part, original, folder)
                        .await
                }
            };
            Ok(ToolOutput::Encoded(encoded?))
        })
    }
}

impl Ffmpeg {
    async fn encode_sound(
        &self,
        timing: Timing,
        bitrate: u32,
        original: &Object,
        folder: &Path,
    ) -> Result<EncodedFiles, EncodeError> {
        let call = sound_call(&timing, bitrate);
        self.call(call, original, folder).await?;
        let (_, segments) = self.made_in(folder).await?;
        Ok(EncodedFiles {
            init: folder.join(INIT),
            codec: SOUND_CODEC.into(),
            segments,
        })
    }

    async fn encode_part(
        &self,
        rendition: Rendition,
        timing: Timing,
        part: Part,
        original: &Object,
        folder: &Path,
    ) -> Result<EncodedFiles, EncodeError> {
        let call = part_call(&rendition, &timing, &part);
        let progress = self.call(call, original, folder).await?;
        let made = frames_in(&progress).ok_or(EncodeError::Unknown)?;
        if made == 0 {
            return Err(EncodeError::Empty);
        }
        // Nobody knows the exact end of the last part before it is made.
        if made != part.frames && !part.is_last {
            let planned = part.frames;
            return Err(EncodeError::FrameCount { made, planned });
        }
        let (init, segments) = self.made_in(folder).await?;
        Ok(EncodedFiles {
            init: folder.join(INIT),
            codec: picture_codec(&init).ok_or(EncodeError::Unknown)?,
            segments,
        })
    }

    /// The init segment, and a list of the others.
    async fn made_in(&self, folder: &Path) -> Result<(Vec<u8>, Vec<SegmentFile>), EncodeError> {
        let (disk, folder) = (self.env.disk.clone(), folder.to_owned());
        let reading = self.env.blocking(move || {
            let read = |name| {
                let file = disk.open(&folder.join(name))?;
                let mut data = vec![0; usize::try_from(file.size()?).unwrap_or(usize::MAX)];
                file.read_at(0, &mut data)?;
                io::Result::Ok(data)
            };
            let playlist = String::from_utf8_lossy(&read(PLAYLIST)?).into_owned();
            let segments = segments(&playlist, &folder).ok_or(EncodeError::Unknown)?;
            if segments.is_empty() {
                return Err(EncodeError::Empty);
            }
            Ok((read(INIT)?, segments))
        });
        reading.await?
    }
}

fn sound_call(timing: &Timing, bitrate: u32) -> Call {
    let origin = seconds(timing.origin_micros);
    let filters = format!("asetpts=PTS-({origin})/TB,aresample=48000:async=1:first_pts=0");
    let mut output_options = words("-map 0:a:0 -vn -af");
    output_options.push(filters.into());
    output_options.extend(words(&format!("-c:a aac -b:a {bitrate} -ac 2 -bsf:a")));
    // AAC begins with a frame of silence before zero. hls.js takes its time for a huge one, and then
    // waits forever.
    output_options.push(r"noise=drop=lt(pts\,0)".into());
    output_options.extend(hls_options(timing));
    Call {
        tool: Tool::Ffmpeg,
        input_options: words("-copyts"),
        output_options,
    }
}

fn part_call(rendition: &Rendition, timing: &Timing, part: &Part) -> Call {
    let Rendition {
        width,
        height,
        max_bitrate,
    } = rendition;
    let (frames, per_seconds) = timing.frame_rate.fraction();
    let start_micros =
        u64::from(part.first_frame) * u64::from(per_seconds) * 1_000_000 / u64::from(frames);
    let start = seconds(i64::try_from(start_micros).unwrap_or(i64::MAX));
    let origin = seconds(timing.origin_micros);

    let mut input_options = words("-threads 2 -copyts");
    if part.first_frame > 0 {
        // Starts at the keyframe before the part. The filter `fps` drops what comes too early.
        input_options.extend(words(&format!("-ss {start} -noaccurate_seek")));
    }
    // Colors or a size that change on the way would otherwise make all pictures two frames late.
    input_options.extend(words("-reinit_filter 0"));

    let filters = format!(
        "setpts=PTS-({origin})/TB,fps={frames}/{per_seconds}:start_time={start},\
         scale={width}:{height}:flags=bicubic,format=yuv420p"
    );
    let mut output_options = words("-map 0:V:0 -vf");
    output_options.push(filters.into());
    if !part.is_last {
        output_options.extend(words(&format!("-frames:v {}", part.frames)));
    }
    let keyframe = timing.frames_per_keyframe;
    let buffer = max_bitrate.saturating_mul(2);
    // Under a bitrate limit, two threads of x264 make different bytes each time.
    output_options.extend(words(&format!(
        "-c:v libx264 -preset veryfast -profile:v main -crf 23 \
         -maxrate {max_bitrate} -bufsize {buffer} \
         -g {keyframe} -keyint_min {keyframe} -sc_threshold 0 -threads 1 \
         -stats_period 60 -progress -"
    )));
    output_options.extend(hls_options(timing));
    Call {
        tool: Tool::Ffmpeg,
        input_options,
        output_options,
    }
}

/// Keeps the true times in every segment, so that the parts fit together as they are.
fn hls_options(timing: &Timing) -> Vec<OsString> {
    let (frames, seconds) = timing.frame_rate.fraction();
    let segment = f64::from(timing.frames_per_segment().get()) * f64::from(seconds);
    // A little less, so that rounding never moves a cut to the next keyframe.
    let segment = segment / f64::from(frames) - 0.01;
    words(&format!(
        "-avoid_negative_ts disabled -f hls -hls_playlist_type vod -hls_time {segment:.3} \
         -hls_segment_type fmp4 -hls_fmp4_init_filename {INIT} \
         -hls_segment_options movflags=+frag_discont+negative_cts_offsets \
         -hls_segment_filename %03d.m4s {PLAYLIST}"
    ))
}

fn words(text: &str) -> Vec<OsString> {
    text.split_whitespace().map(OsString::from).collect()
}

fn seconds(micros: i64) -> String {
    let sign = if micros < 0 { "-" } else { "" };
    let micros = micros.unsigned_abs();
    format!("{sign}{}.{:06}", micros / 1_000_000, micros % 1_000_000)
}

/// How many frames FFmpeg has written, from the last of its reports.
fn frames_in(progress: &[u8]) -> Option<u32> {
    let progress = String::from_utf8_lossy(progress);
    let mut reports = progress.lines().rev();
    let last = reports.find_map(|line| line.strip_prefix("frame="))?;
    last.trim().parse().ok()
}

/// From FFmpeg's playlist, where the name of a segment follows its length.
fn segments(playlist: &str, folder: &Path) -> Option<Vec<SegmentFile>> {
    let mut lines = playlist.lines();
    let mut segments = Vec::new();
    while let Some(line) = lines.next() {
        let Some(length) = line.strip_prefix("#EXTINF:") else {
            continue;
        };
        let length: f64 = length.trim_end_matches(',').parse().ok()?;
        segments.push(SegmentFile {
            path: folder.join(lines.next()?),
            duration_micros: (length * 1e6).round() as u32,
        });
    }
    Some(segments)
}

/// From the profile and the level in the settings of the decoder.
fn picture_codec(init: &[u8]) -> Option<String> {
    let name = b"avcC";
    let start = init.windows(name.len()).position(|it| it == name)?;
    let settings = init.get(start + name.len()..)?;
    let [_version, profile, limits, level] = *settings.first_chunk::<4>()?;
    Some(format!("avc1.{profile:02x}{limits:02x}{level:02x}"))
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use video_types::FrameRate;

    use super::*;

    const TIMING: Timing = Timing {
        origin_micros: -7_000,
        frame_rate: FrameRate::Fps29_97,
        frames_per_keyframe: NonZeroU32::new(60).unwrap(),
        keyframes_per_segment: NonZeroU32::new(3).unwrap(),
    };
    const RENDITION: Rendition = Rendition {
        width: 640,
        height: 360,
        max_bitrate: 700_000,
    };

    fn part(number: u32, is_last: bool) -> String {
        let part = Part {
            number,
            first_frame: number * 900,
            frames: 900,
            is_last,
        };
        let call = part_call(&RENDITION, &TIMING, &part);
        let options = [call.input_options, vec!["|".into()], call.output_options].concat();
        let options = options.iter().map(|it| it.to_str().unwrap());
        options.collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn a_part_begins_and_ends_at_exact_frames() {
        let middle = part(2, false);
        assert!(
            middle.contains("-ss 60.060000 -noaccurate_seek"),
            "{middle}"
        );
        assert!(middle.contains("setpts=PTS-(-0.007000)/TB,"), "{middle}");
        assert!(middle.contains("fps=30000/1001:start_time=60.060000,"));
        assert!(middle.contains("-frames:v 900"), "{middle}");
        assert!(middle.contains("-hls_time 5.996"), "{middle}");
        assert!(middle.contains("-maxrate 700000 -bufsize 1400000"));
        assert!(!part(0, false).contains("-ss"));
        assert!(!part(2, true).contains("-frames:v"));
    }

    #[test]
    fn the_last_report_counts() {
        let reports = b"frame=0\nprogress=continue\nframe= 900\nfps=1\nprogress=end\n";
        assert_eq!(frames_in(reports), Some(900));
        assert_eq!(frames_in(b"frame=many\n"), None);
        assert_eq!(frames_in(b""), None);
    }

    #[test]
    fn a_playlist_names_the_segments_and_their_lengths() {
        let playlist = "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:6.006000,\n000.m4s\n\
                        #EXTINF:1.001000,\n001.m4s\n#EXT-X-ENDLIST\n";
        let segment = |name, duration_micros| SegmentFile {
            path: Path::new("/job").join(name),
            duration_micros,
        };
        let expected = vec![segment("000.m4s", 6_006_000), segment("001.m4s", 1_001_000)];
        assert_eq!(segments(playlist, Path::new("/job")), Some(expected));
        assert_eq!(segments("#EXTINF:6.0,", Path::new("/job")), None);
        assert_eq!(segments("#EXTM3U\n", Path::new("/job")), Some(vec![]));
    }

    #[test]
    fn the_codec_is_in_the_init_segment() {
        let init = b"....avcC\x01\x4d\x40\x1e\xff";
        assert_eq!(picture_codec(init).as_deref(), Some("avc1.4d401e"));
        assert_eq!(picture_codec(b"....avcC\x01\x4d"), None);
        assert_eq!(picture_codec(b"...."), None);
    }
}
