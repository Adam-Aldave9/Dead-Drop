//! Originals for the tests of the probe and of the parts. Every picture carries its own number, so
//! a test can tell which picture it sees, even after scaling and encoding.

use std::{
    path::{Path, PathBuf},
    process::Command,
    thread,
};

use super::make;

/// Longer than two parts of 30 seconds, so that one part is neither the first nor the last.
const PICTURES: &str = "testsrc2=s=160x90:r=30:d=65";
const SOUND: &str = "-f lavfi -i sine=r=48000:d=65 -c:a aac";
/// Not without loss, because x264 then makes no B-frames.
const H264: &str = "-c:v libx264 -preset veryfast -crf 18 -pix_fmt yuv420p";
/// The first cell is always white and the last three are black. The others are the number.
const CELLS: usize = 16;
const BITS: usize = 12;
const SLIDE_SECONDS: i64 = 7;

pub const ALL: [fn(&Path) -> Clip; 14] = [
    closed_groups,
    open_groups,
    hevc,
    vp9,
    fps_59_94,
    variable_rate,
    distant_keyframes,
    late_sound,
    rotated,
    still_slides,
    mkv,
    new_colors,
    new_size,
    missing_pictures,
];

pub struct Clip {
    pub name: &'static str,
    pub path: PathBuf,
    pub file: Vec<u8>,
    pub facts: Facts,
    pub pictures: Vec<Picture>,
}

/// What the probe has to find in a clip.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Facts {
    /// So many pictures in so many seconds, as ffprobe's `r_frame_rate` and `avg_frame_rate`.
    pub stated_rate: (u32, u32),
    pub average_rate: (u32, u32),
    /// As shown, which is after the rotation.
    pub size: (u32, u32),
    /// From the first picture to the end of the last one.
    pub length_micros: i64,
    pub picture_start_micros: i64,
    /// `None` if the clip is silent.
    pub sound_start_micros: Option<i64>,
}

const USUAL: Facts = Facts {
    stated_rate: (30, 1),
    average_rate: (30, 1),
    size: (160, 90),
    length_micros: 65_000_000,
    picture_start_micros: 0,
    sound_start_micros: None,
};

/// One picture of the original, with the time that the file gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Picture {
    pub at_micros: i64,
    pub number: u32,
}

impl Clip {
    fn make(folder: &Path, name: &'static str, arguments: &str, facts: Facts) -> Self {
        let file = make(folder, name, arguments);
        let path = folder.join(name);
        let times = rows(&path, "v:0", "frame=pts_time");
        let numbers = numbers(&path);
        assert_eq!(times.len(), numbers.len(), "{name}");
        let pictures = times.iter().zip(numbers).map(|(row, number)| Picture {
            at_micros: micros(&row[0]),
            number,
        });
        Self {
            name,
            file,
            facts,
            pictures: pictures.collect(),
            path,
        }
    }

    /// The number of the picture that the original shows at this moment of its own time.
    pub fn shown_at(&self, micros: i64) -> u32 {
        let begun = self.pictures.partition_point(|it| it.at_micros <= micros);
        self.pictures[begun.saturating_sub(1)].number
    }
}

/// Reads the number in every picture of a file.
pub fn numbers(path: &Path) -> Vec<u32> {
    let options = format!(
        "-map 0:v:0 -fps_mode passthrough -vf crop=iw:ih*2/9:0:0,scale={CELLS}:1:flags=area \
         -pix_fmt gray -f rawvideo -"
    );
    let cells = printed("ffmpeg", path, &options);
    let number = |cells: &[u8]| {
        let is_white: Vec<_> = cells.iter().map(|&cell| cell > 128).collect();
        let (bits, black) = is_white[1..].split_at(BITS);
        assert!(is_white[0] && !black.contains(&true), "{path:?}: {cells:?}");
        bits.iter()
            .rfold(0, |number, &bit| number * 2 + u32::from(bit))
    };
    cells.chunks(CELLS).map(number).collect()
}

/// The width and height of the picture and of one pixel.
pub fn shape(path: &Path) -> String {
    rows(path, "v:0", "stream=width,height,sample_aspect_ratio")[0].join(",")
}

/// When the sound of a file gets loud after a silence, in milliseconds.
pub fn loud_moments(path: &Path) -> Vec<i64> {
    let options = "-map 0:a:0 -af aresample=48000:async=1:first_pts=0 -ac 1 -f s16le -";
    let samples = printed("ffmpeg", path, options);
    let is_loud = |millisecond: &[u8]| {
        let mut samples = millisecond.chunks(2);
        samples.any(|it| i16::from_le_bytes([it[0], it[1]]).unsigned_abs() > 1_000)
    };
    let mut quiet_for = 1_000;
    let mut moments = Vec::new();
    for (at, millisecond) in samples.as_chunks::<96>().0.iter().enumerate() {
        if !is_loud(millisecond) {
            quiet_for += 1;
            continue;
        }
        if quiet_for >= 1_000 {
            moments.push(at as i64);
        }
        quiet_for = 0;
    }
    moments
}

/// Draws a number into every picture. `number` can use `n`, which counts the pictures.
fn numbered(source: &str, number: &str) -> String {
    let bits = (0..BITS).map(|bit| {
        let (x, value) = (10 * (bit + 1), 1 << bit);
        format!(",drawbox=x={x}:w=10:h=20:c=white:t=fill:enable='bitand({number},{value})'")
    });
    let bits: String = bits.collect();
    format!(
        "-f lavfi -i {source},drawbox=w=160:h=20:c=black:t=fill,\
         drawbox=w=10:h=20:c=white:t=fill{bits}"
    )
}

pub fn closed_groups(folder: &Path) -> Clip {
    let facts = Facts {
        sound_start_micros: Some(0),
        ..USUAL
    };
    let pictures = numbered(PICTURES, "n");
    let arguments = format!("{pictures} {SOUND} {H264}");
    Clip::make(folder, "closed_groups.mp4", &arguments, facts)
}

/// Some pictures shown before a keyframe need it, and are stored after it.
pub fn open_groups(folder: &Path) -> Clip {
    let pictures = numbered(PICTURES, "n");
    let groups = "-g 100 -keyint_min 100 -sc_threshold 0 -bf 3 -b_strategy 0";
    let arguments = format!("{pictures} {H264} {groups} -x264-params open-gop=1");
    Clip::make(folder, "open_groups.mp4", &arguments, USUAL)
}

pub fn hevc(folder: &Path) -> Clip {
    let pictures = numbered(PICTURES, "n");
    let codec = "-c:v libx265 -preset veryfast -crf 20 -x265-params log-level=error -tag:v hvc1";
    let arguments = format!("{pictures} {codec} -pix_fmt yuv420p");
    Clip::make(folder, "hevc.mp4", &arguments, USUAL)
}

/// Made in two passes, because one pass makes no hidden pictures.
pub fn vp9(folder: &Path) -> Clip {
    let facts = Facts {
        sound_start_micros: Some(-7_000),
        ..USUAL
    };
    let pictures = numbered(PICTURES, "n");
    let log = folder.join("vp9").display().to_string();
    let codec = format!(
        "-c:v libvpx-vp9 -crf 30 -b:v 0 -cpu-used 5 -g 150 -pix_fmt yuv420p -passlogfile {log}"
    );
    make(folder, "vp9_1.webm", &format!("{pictures} {codec} -pass 1"));
    let sound = "-f lavfi -i sine=r=48000:d=65 -c:a libopus";
    let arguments = format!("{pictures} {sound} {codec} -pass 2");
    Clip::make(folder, "vp9.webm", &arguments, facts)
}

pub fn fps_59_94(folder: &Path) -> Clip {
    let facts = Facts {
        stated_rate: (60_000, 1_001),
        average_rate: (60_000, 1_001),
        length_micros: 65_014_950,
        ..USUAL
    };
    let pictures = numbered("testsrc2=s=160x90:r=60000/1001:d=65", "n");
    Clip::make(
        folder,
        "fps_59_94.mp4",
        &format!("{pictures} {H264}"),
        facts,
    )
}

/// Every picture is up to 13 ms late, and from 20 to 40 seconds every second one is missing.
pub fn variable_rate(folder: &Path) -> Clip {
    let facts = Facts {
        stated_rate: (300, 1),
        average_rate: (495_000, 19_499),
        length_micros: 64_980_000,
        ..USUAL
    };
    let pictures = numbered(PICTURES, "n");
    let times = "select='not(between(t,20,40)*mod(n,2))',settb=1/90000,\
                 setpts='PTS+300*mod(round(PTS/3000)*7,5)'";
    let arguments =
        format!("{pictures},{times} -fps_mode passthrough {H264} -video_track_timescale 90000");
    Clip::make(folder, "variable_rate.mp4", &arguments, facts)
}

pub fn distant_keyframes(folder: &Path) -> Clip {
    let pictures = numbered(PICTURES, "n");
    let arguments = format!("{pictures} {H264} -g 600 -keyint_min 600 -sc_threshold 0");
    Clip::make(folder, "distant_keyframes.mp4", &arguments, USUAL)
}

/// The sound begins one AAC frame before 2.5 seconds, and that frame is silent.
pub fn late_sound(folder: &Path) -> Clip {
    let facts = Facts {
        sound_start_micros: Some(2_478_000),
        ..USUAL
    };
    let pictures = numbered(PICTURES, "n");
    let sound = "-itsoffset 2.5 -f lavfi -i sine=r=48000:d=62.5 -c:a aac";
    let arguments = format!("{pictures} {sound} {H264}");
    Clip::make(folder, "late_sound.mp4", &arguments, facts)
}

/// Stored on its side, with a note to turn it.
pub fn rotated(folder: &Path) -> Clip {
    let pictures = numbered(PICTURES, "n");
    let arguments = format!("{pictures},transpose=clock {H264}");
    make(folder, "on_its_side.mp4", &arguments);
    let stored = folder.join("on_its_side.mp4");
    let arguments = format!("-display_rotation 90 -i {} -c copy", stored.display());
    Clip::make(folder, "rotated.mp4", &arguments, USUAL)
}

/// The number is that of the slide.
pub fn still_slides(folder: &Path) -> Clip {
    let slide = format!("floor(n/{})", SLIDE_SECONDS * 30);
    let pictures = numbered("smptehdbars=s=160x90:r=30:d=65", &slide);
    Clip::make(
        folder,
        "still_slides.mp4",
        &format!("{pictures} {H264}"),
        USUAL,
    )
}

/// Its times begin at 10 seconds, and the sound begins one AAC frame before the picture.
pub fn mkv(folder: &Path) -> Clip {
    let facts = Facts {
        picture_start_micros: 10_000_000,
        sound_start_micros: Some(9_979_000),
        ..USUAL
    };
    let pictures = numbered(PICTURES, "n");
    let arguments = format!("{pictures} {SOUND} {H264} -output_ts_offset 10");
    Clip::make(folder, "matroska.mkv", &arguments, facts)
}

/// The colors are described differently after 5 seconds.
pub fn new_colors(folder: &Path) -> Clip {
    let described =
        |name| format!("setparams=colorspace={name}:color_primaries={name}:color_trc={name}");
    let halves = [described("smpte170m"), described("bt709")];
    joined(folder, "new_colors.mp4", 150, halves)
}

pub fn new_size(folder: &Path) -> Clip {
    let halves = ["null", "scale=320:180:flags=neighbor"].map(String::from);
    joined(folder, "new_size.mp4", 975, halves)
}

pub fn missing_pictures(folder: &Path) -> Clip {
    let facts = Facts {
        average_rate: (1_944, 65),
        ..USUAL
    };
    let pictures = numbered(PICTURES, "n");
    let kept = "select='not(eq(n,400)+between(n,898,901)+eq(n,1500))'";
    let arguments = format!("{pictures},{kept} -fps_mode passthrough {H264}");
    Clip::make(folder, "missing_pictures.mp4", &arguments, facts)
}

/// Encodes the pictures before and from `change` with different filters, and joins the results.
fn joined(folder: &Path, name: &'static str, change: u32, filters: [String; 2]) -> Clip {
    let pictures = numbered(PICTURES, "n");
    let halves = [format!("lt(n,{change})"), format!("gte(n,{change})")];
    let paths = [0, 1].map(|half| {
        let (kept, filter) = (&halves[half], &filters[half]);
        let arguments = format!("{pictures},select='{kept}',{filter} -fps_mode passthrough {H264}");
        let half = format!("{name}_{half}.ts");
        make(folder, &half, &arguments);
        folder.join(half).display().to_string()
    });
    let arguments = format!("-i concat:{} -c copy", paths.join("|"));
    Clip::make(folder, name, &arguments, USUAL)
}

fn printed(program: &str, path: &Path, options: &str) -> Vec<u8> {
    let output = Command::new(program)
        .args(["-v", "error", "-i"])
        .arg(path)
        .args(options.split_whitespace())
        .output()
        .unwrap();
    assert!(output.status.success(), "{program}, {path:?}: {output:?}");
    output.stdout
}

/// What ffprobe lists about one stream, or about the whole file if `stream` is empty.
fn rows(path: &Path, stream: &str, entries: &str) -> Vec<Vec<String>> {
    let selected = match stream {
        "" => String::new(),
        stream => format!("-select_streams {stream}"),
    };
    let options = format!("{selected} -show_entries {entries} -of csv=p=0");
    let text = String::from_utf8(printed("ffprobe", path, &options)).unwrap();
    let rows = text.lines().filter(|line| !line.is_empty());
    rows.map(|row| row.trim_end_matches(','))
        .map(|row| row.split(',').map(String::from).collect())
        .collect()
}

fn micros(seconds: &str) -> i64 {
    (seconds.parse::<f64>().unwrap() * 1e6).round() as i64
}

fn rate(text: &str) -> (u32, u32) {
    let (pictures, seconds) = text.split_once('/').unwrap();
    (pictures.parse().unwrap(), seconds.parse().unwrap())
}

/// When each keyframe is shown, and how many pictures stored after it are shown before it.
fn keyframes(clip: &Clip) -> Vec<(i64, usize)> {
    let mut keyframes: Vec<(i64, usize)> = vec![];
    for packet in rows(&clip.path, "v:0", "packet=pts_time,flags") {
        let at = micros(&packet[0]);
        match keyframes.last_mut() {
            _ if packet[1].starts_with('K') => keyframes.push((at, 0)),
            Some((keyframe, early)) if at < *keyframe => *early += 1,
            _ => {}
        }
    }
    keyframes
}

fn has_b_frames(clip: &Clip) -> bool {
    let types = rows(&clip.path, "v:0", "frame=pict_type");
    types.iter().any(|row| row[0] == "B")
}

/// How long each picture is shown, except for the last one.
fn gaps(clip: &Clip) -> Vec<i64> {
    let pairs = clip.pictures.windows(2);
    pairs
        .map(|pair| pair[1].at_micros - pair[0].at_micros)
        .collect()
}

fn codec(clip: &Clip) -> String {
    rows(&clip.path, "v:0", "stream=codec_name")[0][0].clone()
}

fn facts_in(clip: &Clip) -> Facts {
    let entries = "stream=width,height,r_frame_rate,avg_frame_rate";
    let video = &rows(&clip.path, "v:0", entries)[0];
    let (width, height) = (video[0].parse().unwrap(), video[1].parse().unwrap());
    let is_turned = !rows(&clip.path, "v:0", "stream_side_data=rotation").is_empty();
    let sound = rows(&clip.path, "a:0", "stream=start_time");
    let last = rows(&clip.path, "v:0", "frame=pts_time,duration_time");
    let last = last.last().unwrap();
    let start = clip.pictures[0].at_micros;
    Facts {
        stated_rate: rate(&video[2]),
        average_rate: rate(&video[3]),
        size: if is_turned {
            (height, width)
        } else {
            (width, height)
        },
        length_micros: micros(&last[0]) + micros(&last[1]) - start,
        picture_start_micros: start,
        sound_start_micros: sound.first().map(|row| micros(&row[0])),
    }
}

/// Every picture has to come when it was drawn, however the file stores it.
fn check_times(clip: &Clip) {
    let (numbers, seconds) = match clip.name {
        "still_slides.mp4" => (1, SLIDE_SECONDS),
        "fps_59_94.mp4" => (60_000, 1_001),
        _ => (30, 1),
    };
    let mut previous = None;
    for picture in &clip.pictures {
        if previous.replace(picture.number) == Some(picture.number) {
            continue;
        }
        let drawn = i64::from(picture.number) * 1_000_000 * seconds / numbers;
        let late = picture.at_micros - clip.facts.picture_start_micros - drawn;
        // Shorter than any picture is shown, but enough for `variable_rate`.
        assert!(
            (-1_000..14_000).contains(&late),
            "{}: {picture:?}",
            clip.name
        );
    }
}

#[test]
#[ignore = "needs the FFmpeg of the image"]
fn every_clip_has_its_facts_and_its_pictures() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    thread::scope(|scope| {
        for make_clip in ALL {
            scope.spawn(move || {
                let clip = make_clip(folder);
                assert_eq!(facts_in(&clip), clip.facts, "{}", clip.name);
                check_times(&clip);
            });
        }
    });
}

#[test]
#[ignore = "needs the FFmpeg of the image"]
fn groups_are_closed_or_open() {
    let folder = tempfile::tempdir().unwrap();
    let closed = closed_groups(folder.path());
    assert!(has_b_frames(&closed));
    let keyframes_of_closed = keyframes(&closed);
    assert!(keyframes_of_closed.len() > 2);
    assert!(keyframes_of_closed.iter().all(|&(_, early)| early == 0));

    let keyframes = keyframes(&open_groups(folder.path()));
    for join in [30_000_000, 60_000_000] {
        let early = keyframes.iter().find(|&&(at, _)| at == join).unwrap().1;
        assert!(early > 0, "{join}");
    }
}

#[test]
#[ignore = "needs the FFmpeg of the image"]
fn other_formats_are_what_they_are_named_for() {
    let folder = tempfile::tempdir().unwrap();
    let hevc = hevc(folder.path());
    assert_eq!(codec(&hevc), "hevc");
    assert!(has_b_frames(&hevc));

    let vp9 = vp9(folder.path());
    assert_eq!(codec(&vp9), "vp9");
    let split = "-map 0:v -c copy -bsf:v vp9_superframe_split -f framecrc -";
    let stored = String::from_utf8(printed("ffmpeg", &vp9.path, split)).unwrap();
    let stored = stored.lines().filter(|line| !line.starts_with('#'));
    assert!(stored.count() > vp9.pictures.len(), "no hidden pictures");

    let mkv = mkv(folder.path());
    let kind = b"matroska";
    let header = &mkv.file[..64];
    assert!(header.windows(kind.len()).any(|bytes| bytes == kind));
}

#[test]
#[ignore = "needs the FFmpeg of the image"]
fn pictures_come_at_the_rate_they_are_named_for() {
    let folder = tempfile::tempdir().unwrap();
    let steady = fps_59_94(folder.path());
    assert!(
        gaps(&steady)
            .iter()
            .all(|gap| (16_683..=16_684).contains(gap))
    );

    let variable = variable_rate(folder.path());
    let gaps = gaps(&variable);
    let (shortest, longest) = (gaps.iter().min().unwrap(), gaps.iter().max().unwrap());
    assert!(longest > &(3 * shortest), "{shortest} to {longest}");

    let missing = missing_pictures(folder.path());
    let is_there = |number| missing.pictures.iter().any(|it| it.number == number);
    let gone: Vec<_> = (0..1950).filter(|&number| !is_there(number)).collect();
    assert_eq!(gone, [400, 898, 899, 900, 901, 1500]);
    assert_eq!(missing.shown_at(30_000_000), 897);
    assert_eq!(missing.shown_at(30_100_000), 903);
}

#[test]
#[ignore = "needs the FFmpeg of the image"]
fn keyframes_are_20_seconds_apart() {
    let folder = tempfile::tempdir().unwrap();
    let clip = distant_keyframes(folder.path());
    let times = keyframes(&clip).into_iter().map(|(at, _)| at / 1_000_000);
    assert_eq!(times.collect::<Vec<_>>(), [0, 20, 40, 60]);
}

#[test]
#[ignore = "needs the FFmpeg of the image"]
fn the_sound_begins_late() {
    let folder = tempfile::tempdir().unwrap();
    let clip = late_sound(folder.path());
    let first_packet = &rows(&clip.path, "a:0", "packet=pts_time")[0];
    assert!((2_450_000..=2_500_000).contains(&micros(&first_packet[0])));
}

#[test]
#[ignore = "needs the FFmpeg of the image"]
fn a_rotated_clip_is_stored_on_its_side() {
    let folder = tempfile::tempdir().unwrap();
    let clip = rotated(folder.path());
    assert_eq!(
        rows(&clip.path, "v:0", "stream=width,height")[0],
        ["90", "160"]
    );
}

#[test]
#[ignore = "needs the FFmpeg of the image"]
fn slides_stand_still() {
    let folder = tempfile::tempdir().unwrap();
    let clip = still_slides(folder.path());
    let mut slides: Vec<_> = clip.pictures.iter().map(|it| it.number).collect();
    slides.dedup();
    assert_eq!(slides, (0..10).collect::<Vec<_>>());
    let sizes = rows(&clip.path, "v:0", "packet=size");
    let nearly_empty = sizes
        .iter()
        .filter(|row| row[0].parse::<u32>().unwrap() < 100);
    assert!(nearly_empty.count() > clip.pictures.len() * 9 / 10);
}

#[test]
#[ignore = "needs the FFmpeg of the image"]
fn colors_and_size_change_in_the_middle() {
    let folder = tempfile::tempdir().unwrap();
    let colors = new_colors(folder.path());
    let described = rows(&colors.path, "v:0", "frame=color_space");
    let (before, after) = described.split_at(5 * 30);
    assert!(before.iter().all(|row| row[0] == "smpte170m"));
    assert!(!after.is_empty() && after.iter().all(|row| row[0] == "bt709"));

    let size = new_size(folder.path());
    let sizes = rows(&size.path, "v:0", "frame=width,height");
    let (before, after) = sizes.split_at(sizes.len() / 2);
    assert!(before.iter().all(|row| row[..2] == ["160", "90"]));
    assert!(after.iter().all(|row| row[..2] == ["320", "180"]));
}
