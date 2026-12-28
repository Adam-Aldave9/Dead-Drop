//! The HLS playlists of a processed video, and the chunk behind each address in them.

use std::{fmt, str::FromStr};

use video_types::{ChunkId, Encoded, Planned, Quality, Segment, VersionNumber};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Track {
    Sound,
    Picture(Quality),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum File {
    /// What a player needs before the segments of this part, and of those after it up to the next
    /// such file.
    Init { part: u32 },
    /// Counted from 0 through all parts.
    Segment { number: usize },
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("a playlist never has this address")]
pub(crate) struct InvalidAddress;

/// The sizes and the sound of the newest version, or `None` before the first one.
pub(crate) fn master(planned: &Planned) -> Option<String> {
    let (&version, published) = planned.versions.last_key_value()?;
    let mut lines = vec![
        "#EXTM3U".into(),
        "#EXT-X-VERSION:7".into(),
        "#EXT-X-INDEPENDENT-SEGMENTS".into(),
    ];
    let sound = if published.has_sound {
        let uri = track_address(version, Track::Sound);
        lines.push(format!(
            "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"sound\",NAME=\"Sound\",DEFAULT=YES,\
             AUTOSELECT=YES,CHANNELS=\"2\",URI=\"{uri}\""
        ));
        Some(planned.sound.as_ref()?)
    } else {
        None
    };
    let sound_bitrate = sound.map_or(0, |sound| peak_bitrate(&sound.segments));
    let sound_codec = sound.map_or(String::new(), |sound| format!(",{}", sound.codec));
    let sound_group = sound.map_or("", |_| ",AUDIO=\"sound\"");
    let (frames, seconds) = planned.plan.timing.frame_rate.fraction();
    let frame_rate = f64::from(frames) / f64::from(seconds);

    for &quality in &published.qualities {
        let rendition = planned.plan.renditions.get(&quality)?;
        let parts = planned.parts.get(&quality)?;
        let codec = &parts.values().next()?.codec;
        let bitrates = parts.values().map(|part| peak_bitrate(&part.segments));
        let bitrate = bitrates.max()?.saturating_add(sound_bitrate);
        let (width, height) = (rendition.width, rendition.height);
        lines.push(format!(
            "#EXT-X-STREAM-INF:BANDWIDTH={bitrate},RESOLUTION={width}x{height},\
             FRAME-RATE={frame_rate:.3},CODECS=\"{codec}{sound_codec}\"{sound_group}"
        ));
        lines.push(track_address(version, Track::Picture(quality)));
    }
    Some(text(&lines))
}

/// The segments of one track, or `None` if the version does not have it.
pub(crate) fn track(planned: &Planned, version: VersionNumber, track: Track) -> Option<String> {
    let parts = parts(planned, version, track)?;
    let segments = parts.iter().flat_map(|(_, part)| &part.segments);
    let longest = segments.map(|segment| u64::from(segment.duration_micros));
    let target = longest.max()?.saturating_add(500_000) / 1_000_000;
    let mut lines = vec![
        "#EXTM3U".into(),
        "#EXT-X-VERSION:7".into(),
        format!("#EXT-X-TARGETDURATION:{}", target.max(1)),
        "#EXT-X-PLAYLIST-TYPE:VOD".into(),
    ];
    let mut init = None;
    let mut numbers = 0..;
    for (part, encoded) in parts {
        if init.replace(encoded.init) != Some(encoded.init) {
            lines.push(format!(
                "#EXT-X-MAP:URI=\"{track}/{}\"",
                File::Init { part }
            ));
        }
        for (segment, number) in encoded.segments.iter().zip(&mut numbers) {
            let micros = segment.duration_micros;
            let (seconds, rest) = (micros / 1_000_000, micros % 1_000_000);
            lines.push(format!("#EXTINF:{seconds}.{rest:06},"));
            lines.push(format!("{track}/{}", File::Segment { number }));
        }
    }
    lines.push("#EXT-X-ENDLIST".into());
    Some(text(&lines))
}

pub(crate) fn chunk(
    planned: &Planned,
    version: VersionNumber,
    track: Track,
    file: File,
) -> Option<ChunkId> {
    let parts = parts(planned, version, track)?;
    match file {
        File::Init { part } => {
            let mut parts = parts.into_iter();
            parts.find_map(|(number, encoded)| (number == part).then_some(encoded.init))
        }
        File::Segment { number } => {
            let mut segments = parts.into_iter().flat_map(|(_, part)| &part.segments);
            segments.nth(number).map(|segment| segment.chunk)
        }
    }
}

/// The segments of the picture, which are the same ones in every size. `None` before the first
/// version.
pub(crate) fn segment_count(planned: &Planned) -> Option<usize> {
    let (&version, published) = planned.versions.last_key_value()?;
    let counts = published.qualities.iter().filter_map(|&quality| {
        let parts = parts(planned, version, Track::Picture(quality))?;
        Some(parts.iter().map(|(_, part)| part.segments.len()).sum())
    });
    counts.max()
}

/// The sound is one part, because a single job makes all of it.
fn parts(planned: &Planned, version: VersionNumber, track: Track) -> Option<Vec<(u32, &Encoded)>> {
    let published = planned.versions.get(&version)?;
    match track {
        Track::Sound if published.has_sound => Some(vec![(0, planned.sound.as_ref()?)]),
        Track::Picture(quality) if published.qualities.contains(&quality) => {
            let parts = planned.parts.get(&quality)?.iter();
            Some(parts.map(|(&number, part)| (number, part)).collect())
        }
        Track::Sound | Track::Picture(_) => None,
    }
}

/// Bits per second. A short rest at the end does not count, because HLS only asks for the peak of
/// stretches that are at least half as long as a usual segment.
fn peak_bitrate(segments: &[Segment]) -> u64 {
    let duration = |segment: &Segment| u64::from(segment.duration_micros);
    let longest = segments.iter().map(duration).max().unwrap_or(0);
    let usual = segments
        .iter()
        .filter(|segment| duration(segment) * 2 >= longest);
    let bitrates = usual.filter_map(|segment| {
        let bits = u64::from(segment.size) * 8;
        (bits * 1_000_000).checked_div(duration(segment))
    });
    bitrates.max().unwrap_or(0)
}

/// Seen from the address of the master playlist.
fn track_address(version: VersionNumber, track: Track) -> String {
    format!("hls/{version}/{track}.m3u8")
}

fn text(lines: &[String]) -> String {
    lines.iter().flat_map(|line| [line, "\n"]).collect()
}

impl fmt::Display for Track {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sound => f.write_str("sound"),
            Self::Picture(quality) => quality.fmt(f),
        }
    }
}

impl FromStr for Track {
    type Err = InvalidAddress;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if text == "sound" {
            return Ok(Self::Sound);
        }
        text.parse().map(Self::Picture).map_err(|_| InvalidAddress)
    }
}

impl fmt::Display for File {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Init { part } => write!(f, "init-{part}.mp4"),
            Self::Segment { number } => write!(f, "{number}.m4s"),
        }
    }
}

impl FromStr for File {
    type Err = InvalidAddress;

    /// Accepts only what `Display` writes, so that each file has one address in a cache.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let init = text.strip_prefix("init-").and_then(|rest| {
            let part = rest.strip_suffix(".mp4")?.parse().ok()?;
            Some(Self::Init { part })
        });
        let segment = || {
            let number = text.strip_suffix(".m4s")?.parse().ok()?;
            Some(Self::Segment { number })
        };
        init.or_else(segment)
            .filter(|file| file.to_string() == text)
            .ok_or(InvalidAddress)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        iter,
        num::NonZeroU32,
    };

    use video_types::{FrameRate, Plan, Rendition, Timing, Version};

    use super::*;

    const SMALL: Quality = Quality::new(360);
    const LARGE: Quality = Quality::new(720);
    const FIRST: VersionNumber = VersionNumber::new(1);
    const SECOND: VersionNumber = VersionNumber::new(2);

    /// Named after its place, so that a mix-up shows.
    fn encoded(name: &str, codec: &str, segments: &[(u32, u32)]) -> Encoded {
        let segments = segments.iter().enumerate();
        Encoded {
            init: ChunkId::of(codec.as_bytes()),
            codec: codec.into(),
            segments: segments
                .map(|(index, &(size, duration_micros))| Segment {
                    chunk: ChunkId::of(format!("{name} {index}").as_bytes()),
                    size,
                    duration_micros,
                })
                .collect(),
        }
    }

    /// 38 seconds. Version 1 has 360p without sound, and version 2 has everything.
    fn planned() -> Planned {
        let number = |number| NonZeroU32::new(number).unwrap();
        let rendition = |width, height, max_bitrate| Rendition {
            width,
            height,
            max_bitrate,
        };
        let parts = |quality, codec, size| {
            let long = [(size, 6_006_000); 5];
            let short = [(size, 6_006_000), (size, 2_002_000)];
            let part = |number, segments| {
                (
                    number,
                    encoded(&format!("{quality} {number}"), codec, segments),
                )
            };
            (quality, BTreeMap::from([part(0, &long), part(1, &short)]))
        };
        let version = |qualities: &[Quality], has_sound| Version {
            qualities: BTreeSet::from_iter(qualities.iter().copied()),
            has_sound,
        };
        Planned {
            plan: Plan {
                timing: Timing {
                    origin_micros: 0,
                    frame_rate: FrameRate::Fps29_97,
                    frames_per_keyframe: number(60),
                    keyframes_per_segment: number(3),
                },
                frames: number(1_140),
                segments_per_part: number(5),
                renditions: BTreeMap::from([
                    (SMALL, rendition(640, 360, 700_000)),
                    (LARGE, rendition(1280, 720, 2_800_000)),
                ]),
                sound_bitrate: Some(128_000),
            },
            sound: Some(encoded(
                "sound",
                "mp4a.40.2",
                &[
                    (96_102, 5_994_667),
                    (96_102, 5_994_667),
                    (32_000, 2_005_333),
                ],
            )),
            parts: BTreeMap::from([
                parts(SMALL, "avc1.4d401e", 450_000),
                parts(LARGE, "avc1.4d401f", 2_000_000),
            ]),
            versions: BTreeMap::from([
                (FIRST, version(&[SMALL], false)),
                (SECOND, version(&[SMALL, LARGE], true)),
            ]),
        }
    }

    #[test]
    fn the_playlists_match_the_saved_examples() {
        let mut planned = planned();
        let small = include_str!("../testdata/360p.m3u8");
        let sound = include_str!("../testdata/sound.m3u8");
        let both = include_str!("../testdata/master-with-sound.m3u8");
        assert_eq!(master(&planned).unwrap(), both);
        assert_eq!(track(&planned, SECOND, Track::Sound).unwrap(), sound);
        for version in [FIRST, SECOND] {
            let playlist = track(&planned, version, Track::Picture(SMALL));
            assert_eq!(playlist.unwrap(), small);
        }

        planned.versions.remove(&SECOND);
        let silent = include_str!("../testdata/master-without-sound.m3u8");
        assert_eq!(master(&planned).unwrap(), silent);
        planned.versions.clear();
        assert_eq!(master(&planned), None);
    }

    #[test]
    fn every_address_in_a_playlist_leads_to_its_chunk() {
        let planned = planned();
        let master = master(&planned).unwrap();
        let mut found = Vec::new();
        for address in addresses(&master) {
            let name = address.strip_prefix("hls/2/").unwrap();
            let name: Track = name.strip_suffix(".m3u8").unwrap().parse().unwrap();
            let playlist = track(&planned, SECOND, name).unwrap();
            for address in addresses(&playlist) {
                let (folder, file) = address.split_once('/').unwrap();
                assert_eq!(folder.parse(), Ok(name));
                let file = file.parse().unwrap();
                found.push(chunk(&planned, SECOND, name, file).unwrap());
            }
        }

        let tracks = [
            vec![planned.sound.as_ref().unwrap()],
            planned.parts[&SMALL].values().collect(),
            planned.parts[&LARGE].values().collect(),
        ];
        let expected = tracks.iter().flat_map(|parts| {
            let segments = parts.iter().flat_map(|part| &part.segments);
            iter::once(parts[0].init).chain(segments.map(|segment| segment.chunk))
        });
        assert_eq!(found, expected.collect::<Vec<_>>());
    }

    #[test]
    fn a_part_with_another_init_segment_names_it() {
        let mut planned = planned();
        let last = planned.parts.get_mut(&SMALL).unwrap().get_mut(&1).unwrap();
        last.init = ChunkId::of(b"another");
        let small = Track::Picture(SMALL);
        let playlist = track(&planned, SECOND, small).unwrap();
        let (before, after) = playlist.split_once("360p/4.m4s\n").unwrap();
        assert!(before.contains("#EXT-X-MAP:URI=\"360p/init-0.mp4\"\n"));
        assert!(after.starts_with("#EXT-X-MAP:URI=\"360p/init-1.mp4\"\n#EXTINF:6.006000,\n"));
        let init = chunk(&planned, SECOND, small, File::Init { part: 1 });
        assert_eq!(init, Some(ChunkId::of(b"another")));
    }

    #[test]
    fn what_a_version_lacks_is_not_found() {
        let planned = planned();
        let third = VersionNumber::new(3);
        let (small, large) = (Track::Picture(SMALL), Track::Picture(LARGE));
        let other = Track::Picture(Quality::new(480));
        for (version, name) in [
            (FIRST, large),
            (FIRST, Track::Sound),
            (SECOND, other),
            (third, small),
        ] {
            let first = File::Segment { number: 0 };
            assert_eq!(track(&planned, version, name), None);
            assert_eq!(chunk(&planned, version, name, first), None);
        }
        for file in [File::Segment { number: 7 }, File::Init { part: 2 }] {
            assert_eq!(chunk(&planned, SECOND, small, file), None);
        }
    }

    #[test]
    fn only_the_picture_of_a_published_version_has_segments_to_count() {
        let mut planned = planned();
        assert_eq!(segment_count(&planned), Some(7));
        planned.versions.clear();
        assert_eq!(segment_count(&planned), None);
    }

    #[test]
    fn a_file_has_only_one_address() {
        for text in ["0.m4s", "12.m4s", "init-0.mp4", "init-7.mp4"] {
            assert_eq!(text.parse::<File>().unwrap().to_string(), text);
        }
        for text in [
            "",
            ".m4s",
            "00.m4s",
            "+1.m4s",
            "-1.m4s",
            "1.mp4",
            "init.mp4",
            "init-01.mp4",
            "init-0.m4s",
            "99999999999999999999.m4s",
        ] {
            assert_eq!(text.parse::<File>(), Err(InvalidAddress), "{text}");
        }
        assert_eq!("Sound".parse::<Track>(), Err(InvalidAddress));
    }

    #[test]
    fn strange_segments_do_not_stop_the_gateway() {
        let mut planned = planned();
        let strange = [(u32::MAX, 0), (u32::MAX, 1), (0, u32::MAX)];
        planned.sound = Some(encoded("sound", "mp4a.40.2", &strange));
        assert!(master(&planned).is_some());
        assert!(track(&planned, SECOND, Track::Sound).is_some());
        planned.sound = Some(encoded("sound", "mp4a.40.2", &[]));
        assert!(master(&planned).is_some());
        assert_eq!(track(&planned, SECOND, Track::Sound), None);
    }

    fn addresses(playlist: &str) -> impl Iterator<Item = &str> {
        playlist
            .lines()
            .filter_map(|line| match line.split_once("URI=\"") {
                Some((_, uri)) => uri.strip_suffix('"'),
                None => (!line.starts_with('#')).then_some(line),
            })
    }
}
