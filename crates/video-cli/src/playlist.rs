//! Reads HLS playlists, as far as a gateway writes them.

use std::{collections::BTreeMap, str, time::Duration};

use video_types::Quality;

use crate::InvalidPlaylist;

/// All addresses are complete paths.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Master {
    pub(crate) sound: Option<String>,
    pub(crate) pictures: BTreeMap<Quality, String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Segment {
    /// What a player needs before it can play this segment.
    pub(crate) init: String,
    pub(crate) path: String,
    pub(crate) duration: Duration,
}

pub(crate) fn master(path: &str, data: &[u8]) -> Result<Master, InvalidPlaylist> {
    read_master(path, data).ok_or_else(|| InvalidPlaylist { path: path.into() })
}

pub(crate) fn segments(path: &str, data: &[u8]) -> Result<Vec<Segment>, InvalidPlaylist> {
    read_segments(path, data).ok_or_else(|| InvalidPlaylist { path: path.into() })
}

fn read_master(path: &str, data: &[u8]) -> Option<Master> {
    let mut lines = lines(data)?;
    let mut master = Master {
        sound: None,
        pictures: BTreeMap::new(),
    };
    while let Some(line) = lines.next() {
        if let Some(sound) = line.strip_prefix("#EXT-X-MEDIA:TYPE=AUDIO,") {
            master.sound = Some(resolve(path, attribute(sound, "URI")?));
        } else if line.starts_with("#EXT-X-STREAM-INF:") {
            let address = lines.next()?;
            let (_, file) = address.rsplit_once('/')?;
            let quality = file.strip_suffix(".m3u8")?.parse().ok()?;
            master.pictures.insert(quality, resolve(path, address));
        }
    }
    (!master.pictures.is_empty()).then_some(master)
}

fn read_segments(path: &str, data: &[u8]) -> Option<Vec<Segment>> {
    let (mut init, mut duration, mut is_complete) = (None, None, false);
    let mut segments = Vec::new();
    for line in lines(data)? {
        if let Some(map) = line.strip_prefix("#EXT-X-MAP:") {
            init = Some(resolve(path, attribute(map, "URI")?));
        } else if let Some(seconds) = line.strip_prefix("#EXTINF:") {
            let (seconds, _title) = seconds.split_once(',')?;
            duration = Some(Duration::try_from_secs_f64(seconds.parse().ok()?).ok()?);
        } else if !line.starts_with('#') {
            segments.push(Segment {
                init: init.clone()?,
                path: resolve(path, line),
                duration: duration.take()?,
            });
        }
        is_complete = line == "#EXT-X-ENDLIST";
    }
    (is_complete && !segments.is_empty()).then_some(segments)
}

fn lines(data: &[u8]) -> Option<str::Lines<'_>> {
    let mut lines = str::from_utf8(data).ok()?.lines();
    (lines.next() == Some("#EXTM3U")).then_some(lines)
}

/// The value of one attribute in a list. A comma between quotes does not end a value.
fn attribute<'a>(mut list: &'a str, name: &str) -> Option<&'a str> {
    loop {
        let (key, rest) = list.split_once('=')?;
        let (value, rest) = match rest.strip_prefix('"') {
            Some(quoted) => quoted.split_once('"')?,
            None => rest.split_at(rest.find(',').unwrap_or(rest.len())),
        };
        if key == name {
            return Some(value);
        }
        list = rest.strip_prefix(',')?;
    }
}

/// An address in a playlist counts from the folder of that playlist.
fn resolve(playlist: &str, address: &str) -> String {
    match playlist.rsplit_once('/') {
        Some((folder, _)) if !address.starts_with('/') => format!("{folder}/{address}"),
        Some(_) | None => address.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATH: &str = "/v1/videos/7/master.m3u8";

    #[test]
    fn the_saved_playlists_of_the_gateway_are_understood() {
        let both = include_bytes!("../../video-gateway/testdata/master-with-sound.m3u8");
        let picture = |short_side, address: &str| (Quality::new(short_side), address.to_owned());
        let expected = Master {
            sound: Some("/v1/videos/7/hls/2/sound.m3u8".into()),
            pictures: BTreeMap::from([
                picture(360, "/v1/videos/7/hls/2/360p.m3u8"),
                picture(720, "/v1/videos/7/hls/2/720p.m3u8"),
            ]),
        };
        assert_eq!(master(PATH, both), Ok(expected));

        let silent = include_bytes!("../../video-gateway/testdata/master-without-sound.m3u8");
        let expected = Master {
            sound: None,
            pictures: BTreeMap::from([picture(360, "/v1/videos/7/hls/1/360p.m3u8")]),
        };
        assert_eq!(master(PATH, silent), Ok(expected));

        let track = include_bytes!("../../video-gateway/testdata/360p.m3u8");
        let segments = segments("/v1/videos/7/hls/1/360p.m3u8", track).unwrap();
        assert_eq!(segments.len(), 7);
        let last = Segment {
            init: "/v1/videos/7/hls/1/360p/init-0.mp4".into(),
            path: "/v1/videos/7/hls/1/360p/6.m4s".into(),
            duration: Duration::from_millis(2_002),
        };
        assert_eq!(segments[6], last);
    }

    #[test]
    fn a_segment_needs_the_last_init_segment_before_it() {
        let text = "#EXTM3U\n#EXT-X-MAP:URI=\"a\"\n#EXTINF:1,\n0\n\
                    #EXT-X-MAP:URI=\"b\"\n#EXTINF:1,\n1\n#EXTINF:1,\n2\n#EXT-X-ENDLIST\n";
        let segments = segments("/list", text.as_bytes()).unwrap();
        let needed: Vec<_> = segments.iter().map(|segment| &*segment.init).collect();
        assert_eq!(needed, ["/a", "/b", "/b"]);
    }

    #[test]
    fn anything_else_is_refused() {
        let is_refused = |text: &str| {
            let refused = InvalidPlaylist { path: PATH.into() };
            assert_eq!(
                master(PATH, text.as_bytes()),
                Err(refused.clone()),
                "{text}"
            );
            assert_eq!(segments(PATH, text.as_bytes()), Err(refused), "{text}");
        };
        for text in [
            "",
            "<html>",
            "#EXTM3U\n",
            "#EXTM3U\n#EXT-X-ENDLIST\n",
            // Without its end, a playlist may have been cut off.
            "#EXTM3U\n#EXT-X-MAP:URI=\"a\"\n#EXTINF:1,\n0\n",
            "#EXTM3U\n#EXTINF:1,\n0\n#EXT-X-ENDLIST\n",
            "#EXTM3U\n#EXT-X-MAP:URI=\"a\"\n0\n#EXT-X-ENDLIST\n",
            "#EXTM3U\n#EXT-X-MAP:URI=\"a\"\n#EXTINF:-1,\n0\n#EXT-X-ENDLIST\n",
            "#EXTM3U\n#EXT-X-MAP:URI=\"a\"\n#EXTINF:NaN,\n0\n#EXT-X-ENDLIST\n",
            "#EXTM3U\n#EXT-X-MAP:URI=\"a\n#EXTINF:1,\n0\n#EXT-X-ENDLIST\n",
            "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\n",
            "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nhls/1/large.m3u8\n",
        ] {
            is_refused(text);
        }
        assert!(segments(PATH, &[0xff]).is_err());
    }

    #[test]
    fn a_comma_between_quotes_does_not_end_a_value() {
        let list = "BANDWIDTH=1,CODECS=\"a,URI=b\",URI=\"c\"";
        assert_eq!(attribute(list, "BANDWIDTH"), Some("1"));
        assert_eq!(attribute(list, "CODECS"), Some("a,URI=b"));
        assert_eq!(attribute(list, "URI"), Some("c"));
        assert_eq!(attribute(list, "AUDIO"), None);
    }
}
