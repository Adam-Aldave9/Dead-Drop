//! Looks at an original with ffprobe, which reads little more than its index.

use std::{num::NonZeroU32, path::Path};

use serde::Deserialize;
use video_types::Object;

use crate::{
    Call, CallError, Ffmpeg, Reason, Tool, ToolFailure, ToolOutput,
    plan::{Claims, Rate, Refusal, plan},
};

const ENTRIES: &str = "format=start_time,duration\
    :stream=codec_type,codec_name,width,height,r_frame_rate,avg_frame_rate,start_time,duration\
    :stream_disposition=attached_pic:stream_tags=DURATION:stream_side_data=rotation";

impl Ffmpeg {
    /// Plans how to make HLS from an original, or says why that is not possible.
    pub async fn probe(&self, original: &Object, folder: &Path) -> Result<ToolOutput, ToolFailure> {
        let options = ["-show_entries", ENTRIES, "-of", "json=compact=1"];
        let call = Call {
            tool: Tool::Ffprobe,
            input_options: vec![],
            output_options: options.map(Into::into).to_vec(),
        };
        let planned = match self.call(call, original, folder).await {
            Ok(printed) => {
                let listing: Listing = serde_json::from_slice(&printed).map_err(|error| {
                    ToolFailure(Reason::new(&format!("cannot understand ffprobe: {error}")))
                })?;
                listing.claims().and_then(|claims| plan(&claims))
            }
            Err(CallError::Failed(reason)) => Err(refusal(&reason).ok_or(ToolFailure(reason))?),
            Err(error) => return Err(error.into()),
        };
        Ok(match planned {
            Ok(plan) => ToolOutput::Planned(plan),
            Err(refusal) => ToolOutput::Refused(Reason::new(&refusal.to_string())),
        })
    }
}

/// A refusal is final, so it needs a message that can only come from the file itself. A lack of
/// memory, for example, may be over on the next try.
fn refusal(reason: &Reason) -> Option<Refusal> {
    let message = reason.as_str();
    if message.contains("Cannot allocate memory") {
        None
    } else if message.contains("Format not on whitelist") {
        Some(Refusal::OtherFormat)
    } else if message.contains("Invalid data found when processing input") {
        Some(Refusal::Unreadable(reason.clone()))
    } else {
        None
    }
}

/// What ffprobe prints.
#[derive(Debug, Deserialize)]
struct Listing {
    #[serde(default)]
    streams: Vec<Stream>,
    format: Format,
}

#[derive(Debug, Deserialize)]
struct Format {
    start_time: Option<String>,
    duration: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Stream {
    codec_type: Option<String>,
    codec_name: Option<String>,
    width: Option<i64>,
    height: Option<i64>,
    r_frame_rate: Option<String>,
    avg_frame_rate: Option<String>,
    start_time: Option<String>,
    duration: Option<String>,
    #[serde(default)]
    disposition: Disposition,
    #[serde(default)]
    tags: Tags,
    #[serde(default)]
    side_data_list: Vec<SideData>,
}

#[derive(Debug, Default, Deserialize)]
struct Disposition {
    #[serde(default)]
    attached_pic: u8,
}

#[derive(Debug, Default, Deserialize)]
struct Tags {
    #[serde(rename = "DURATION")]
    duration: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SideData {
    rotation: Option<i64>,
}

impl Listing {
    fn claims(&self) -> Result<Claims, Refusal> {
        let is = |stream: &Stream, kind| stream.codec_type.as_deref() == Some(kind);
        // The cover of an album is a picture as well.
        let is_picture =
            |stream: &&Stream| is(stream, "video") && stream.disposition.attached_pic == 0;
        let picture = self.streams.iter().find(is_picture);
        let picture = picture.ok_or(Refusal::NoPicture)?;
        if picture.codec_name.is_none() {
            return Err(Refusal::UnknownCodec);
        }
        let end = micros(&self.format.duration);
        let picture_end = picture.end_micros().or(end).ok_or(Refusal::NoLength)?;
        let (width, height) = picture.shown_size();
        Ok(Claims {
            stated_rate: rate(&picture.r_frame_rate),
            average_rate: rate(&picture.avg_frame_rate),
            width,
            height,
            origin_micros: micros(&self.format.start_time).unwrap_or(0),
            picture_end_micros: picture_end,
            end_micros: end.unwrap_or(picture_end),
            has_sound: self.streams.iter().any(|stream| is(stream, "audio")),
        })
    }
}

impl Stream {
    /// MP4 states the length of a stream. Matroska files can have a tag, which names its end.
    fn end_micros(&self) -> Option<i64> {
        let length = micros(&self.duration);
        let start = micros(&self.start_time).unwrap_or(0);
        let end = length.and_then(|length| start.checked_add(length));
        end.or_else(|| micros(&self.tags.duration))
    }

    fn shown_size(&self) -> (u32, u32) {
        let [width, height] = [self.width, self.height]
            .map(|side| side.and_then(|side| u32::try_from(side).ok()).unwrap_or(0));
        let rotation = self.side_data_list.iter().find_map(|data| data.rotation);
        let is_on_its_side = rotation.is_some_and(|degrees| degrees.rem_euclid(180) == 90);
        if is_on_its_side {
            (height, width)
        } else {
            (width, height)
        }
    }
}

/// From seconds such as `75.021000`, or a time such as `00:01:15.021000000`.
fn micros(time: &Option<String>) -> Option<i64> {
    let seconds = time.as_deref()?.split(':').try_fold(0.0, |sum, part| {
        let part: f64 = part.parse().ok()?;
        Some(sum * 60.0 + part)
    })?;
    // The conversion stops at the largest number, which is far above any limit.
    seconds
        .is_finite()
        .then_some((seconds * 1e6).round() as i64)
}

/// From a fraction such as `30000/1001`. Without a rate, it is `0/0`.
fn rate(fraction: &Option<String>) -> Option<Rate> {
    let (frames, seconds) = fraction.as_deref()?.split_once('/')?;
    Some(Rate {
        frames: frames.parse::<NonZeroU32>().ok()?,
        seconds: seconds.parse::<NonZeroU32>().ok()?,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn claims(format: Value, streams: Value) -> Result<Claims, Refusal> {
        let listing = json!({ "format": format, "streams": streams });
        serde_json::from_value::<Listing>(listing).unwrap().claims()
    }

    fn picture() -> Value {
        json!({
            "codec_type": "video", "codec_name": "h264", "width": 1920, "height": 1080,
            "r_frame_rate": "30/1", "avg_frame_rate": "2997/100",
            "start_time": "0.500000", "duration": "65.000000",
        })
    }

    fn with(mut stream: Value, key: &str, value: Value) -> Value {
        stream[key] = value;
        stream
    }

    #[test]
    fn an_mp4_states_the_length_of_its_picture() {
        let sound = json!({
            "codec_type": "audio", "r_frame_rate": "0/0", "start_time": "0.000000",
            "duration": "70.000000",
        });
        let format = json!({ "start_time": "0.000000", "duration": "70.000000" });
        let number = |number| NonZeroU32::new(number).unwrap();
        let expected = Claims {
            stated_rate: Some(Rate {
                frames: number(30),
                seconds: number(1),
            }),
            average_rate: Some(Rate {
                frames: number(2_997),
                seconds: number(100),
            }),
            width: 1920,
            height: 1080,
            origin_micros: 0,
            picture_end_micros: 65_500_000,
            end_micros: 70_000_000,
            has_sound: true,
        };
        assert_eq!(claims(format, json!([sound, picture()])), Ok(expected));
    }

    #[test]
    fn a_matroska_file_states_where_it_ends() {
        let mut picture = with(picture(), "start_time", json!("10.000000"));
        picture.as_object_mut().unwrap().remove("duration");
        let format = json!({ "start_time": "9.979000", "duration": "75.021000" });
        let found = claims(format.clone(), json!([picture])).unwrap();
        assert_eq!(found.origin_micros, 9_979_000);
        assert_eq!(found.picture_end_micros, 75_021_000);

        for (tag, end) in [("00:01:15.000000000", 75_000_000), ("soon", 75_021_000)] {
            let tagged = with(picture.clone(), "tags", json!({ "DURATION": tag }));
            let found = claims(format.clone(), json!([tagged])).unwrap();
            assert_eq!(found.picture_end_micros, end, "{tag}");
        }
        let unknown = claims(json!({ "start_time": "-0.007000" }), json!([picture]));
        assert_eq!(unknown, Err(Refusal::NoLength));
    }

    #[test]
    fn a_cover_is_not_the_picture() {
        let cover = with(picture(), "disposition", json!({ "attached_pic": 1 }));
        let small = with(picture(), "width", json!(64));
        let found = claims(json!({}), json!([cover, small])).unwrap();
        assert_eq!((found.width, found.has_sound), (64, false));
        for streams in [json!([cover]), json!([])] {
            assert_eq!(claims(json!({}), streams), Err(Refusal::NoPicture));
        }
    }

    #[test]
    fn a_picture_can_be_stored_on_its_side() {
        for (rotation, size) in [
            (0, (1920, 1080)),
            (90, (1080, 1920)),
            (-90, (1080, 1920)),
            (180, (1920, 1080)),
            (270, (1080, 1920)),
            (i64::from(i32::MIN), (1920, 1080)),
        ] {
            let side_data = json!([{}, { "rotation": rotation }]);
            let turned = with(picture(), "side_data_list", side_data);
            let found = claims(json!({}), json!([turned])).unwrap();
            assert_eq!((found.width, found.height), size, "{rotation}");
        }
    }

    #[test]
    fn odd_values_do_no_harm() {
        let size = |width, height| Err(Refusal::Size { width, height });
        for (key, value, expected) in [
            // The end cannot be computed, so that of the whole file counts.
            ("start_time", json!("9223372036854.775807"), Ok(1950)),
            ("duration", json!("1e300"), Ok(1950)),
            ("duration", json!("nan"), Ok(1950)),
            ("duration", json!(""), Ok(1950)),
            ("duration", json!("-1.000000"), Err(Refusal::NoLength)),
            ("duration", json!("999999.000000"), Err(Refusal::TooLong)),
            ("r_frame_rate", json!("0/0"), Ok(1963)),
            ("r_frame_rate", json!("-30/1"), Ok(1963)),
            ("avg_frame_rate", json!("99999999999/1"), Ok(1965)),
            ("width", json!(-1920), size(0, 1080)),
            ("height", json!(i64::MAX), size(1920, 0)),
        ] {
            let odd = with(picture(), key, value.clone());
            let format = json!({ "start_time": "0.000000", "duration": "65.000000" });
            let planned = claims(format, json!([odd])).and_then(|claims| plan(&claims));
            let frames = planned.map(|plan| plan.frames.get());
            assert_eq!(frames, expected, "{key} {value}");
        }
        assert_eq!(rate(&Some("0/0".into())), None);
        assert_eq!(micros(&Some("nan".into())), None);
        assert_eq!(micros(&Some("1e300".into())), Some(i64::MAX));
        assert_eq!(micros(&Some("-0.007000".into())), Some(-7_000));
    }

    #[test]
    fn only_the_fault_of_the_file_is_final() {
        let invalid =
            "[mov] moov atom not found\nthe original: Invalid data found when processing input";
        let final_one = refusal(&Reason::new(invalid));
        assert_eq!(final_one, Some(Refusal::Unreadable(Reason::new(invalid))));
        for message in [
            "the original: Cannot allocate memory",
            "Cannot allocate memory\nthe original: Invalid data found when processing input",
            "the original: Connection refused",
            "the original: Input/output error",
            "error while loading shared libraries: libva.so.2",
            "ffprobe gave no reason (exit status: 1)",
        ] {
            assert_eq!(refusal(&Reason::new(message)), None, "{message}");
        }
    }
}
