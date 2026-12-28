//! The rules that turn what a file says about itself into a plan.

use std::{collections::BTreeMap, num::NonZeroU32};

use video_types::{FrameRate, LONGEST_VIDEO, Plan, Quality, Rendition, Timing};

use crate::Reason;

const KEYFRAMES_PER_SEGMENT: NonZeroU32 = NonZeroU32::new(3).unwrap();
const SEGMENTS_PER_PART: NonZeroU32 = NonZeroU32::new(5).unwrap();
/// In pixels, on the short side.
const SMALL: u32 = 360;
const LARGE: u32 = 720;
/// In pixels. x264 encodes nothing wider or higher.
const LONGEST_SIDE: u32 = 16_384;
const SOUND_BITRATE: u32 = 128_000;

/// What a file says about itself. Any of it can be wrong, or chosen by an attacker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Claims {
    pub(crate) stated_rate: Option<Rate>,
    pub(crate) average_rate: Option<Rate>,
    /// As shown, which is after the rotation.
    pub(crate) width: u32,
    pub(crate) height: u32,
    pub(crate) origin_micros: i64,
    pub(crate) picture_end_micros: i64,
    /// Later than the end of the picture if the sound goes on.
    pub(crate) end_micros: i64,
    pub(crate) has_sound: bool,
}

/// So many frames in so many seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Rate {
    pub(crate) frames: NonZeroU32,
    pub(crate) seconds: NonZeroU32,
}

/// Why a file cannot be processed, now or later. The page shows it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum Refusal {
    #[error("only MP4, MOV, MKV and WebM files can be processed")]
    OtherFormat,
    #[error("the file cannot be read: {0}")]
    Unreadable(Reason),
    #[error("the file has no picture")]
    NoPicture,
    #[error("the picture is stored in an unknown way")]
    UnknownCodec,
    #[error("a picture of {width} x {height} pixels cannot be processed")]
    Size { width: u32, height: u32 },
    #[error("the file does not say how long the video is")]
    NoLength,
    #[error("the video is longer than {} hours", LONGEST_VIDEO.as_secs() / 3600)]
    TooLong,
}

pub(crate) fn plan(claims: &Claims) -> Result<Plan, Refusal> {
    let origin = claims.origin_micros;
    let since_origin = |end: i64| {
        let length = end.checked_sub(origin).filter(|length| *length > 0);
        let length = length.ok_or(Refusal::NoLength)?.unsigned_abs();
        let is_too_long = u128::from(length) > LONGEST_VIDEO.as_micros();
        (!is_too_long).then_some(length).ok_or(Refusal::TooLong)
    };
    since_origin(claims.end_micros.max(claims.picture_end_micros))?;
    let length = since_origin(claims.picture_end_micros)?;

    let frame_rate = frame_rate(claims);
    let timing = Timing {
        origin_micros: origin,
        frame_rate,
        frames_per_keyframe: frames_in_two_seconds(frame_rate),
        keyframes_per_segment: KEYFRAMES_PER_SEGMENT,
    };
    Ok(Plan {
        timing,
        frames: frames(length, &timing),
        segments_per_part: SEGMENTS_PER_PART,
        renditions: renditions(claims.width, claims.height)?,
        sound_bitrate: claims.has_sound.then_some(SOUND_BITRATE),
    })
}

/// A recording that has lost a few frames has an average just below its real rate, so the average is
/// only the second choice.
fn frame_rate(claims: &Claims) -> FrameRate {
    let halved = claims.stated_rate.and_then(|rate| {
        let (frames, mut seconds) = (u64::from(rate.frames.get()), u64::from(rate.seconds.get()));
        while frames > 30 * seconds {
            seconds *= 2;
        }
        FrameRate::ALL.into_iter().find(|usual| {
            let (usual_frames, usual_seconds) = usual.fraction();
            u64::from(usual_frames) * seconds == frames * u64::from(usual_seconds)
        })
    });
    let nearest = || {
        let average = claims.average_rate?;
        let average = f64::from(average.frames.get()) / f64::from(average.seconds.get());
        let distance = |usual: &FrameRate| {
            let (frames, seconds) = usual.fraction();
            (f64::from(frames) / f64::from(seconds) - average).abs()
        };
        let all = FrameRate::ALL.into_iter();
        all.min_by(|a, b| distance(a).total_cmp(&distance(b)))
    };
    halved.or_else(nearest).unwrap_or(FrameRate::Fps30)
}

fn frames_in_two_seconds(rate: FrameRate) -> NonZeroU32 {
    let (frames, seconds) = rate.fraction();
    NonZeroU32::new((2 * frames).div_ceil(seconds)).unwrap_or(NonZeroU32::MIN)
}

fn frames(length_micros: u64, timing: &Timing) -> NonZeroU32 {
    let (frames, seconds) = timing.frame_rate.fraction();
    let micros = u64::from(seconds) * 1_000_000;
    let claimed = (length_micros * u64::from(frames) + micros / 2) / micros;
    let claimed = u32::try_from(claimed).unwrap_or(u32::MAX);
    // Files often claim a little more than they have, and a part without any frame would fail. The
    // last part runs to the end of the file, so a short rest can be left to the part before it.
    let part = timing
        .frames_per_segment()
        .saturating_mul(SEGMENTS_PER_PART);
    let rest = claimed % part;
    let is_short = rest < timing.frames_per_keyframe.get() && claimed > part.get();
    let frames = if is_short { claimed - rest } else { claimed };
    NonZeroU32::new(frames).unwrap_or(NonZeroU32::MIN)
}

/// Never larger than the original. H.264 needs even numbers here.
fn renditions(width: u32, height: u32) -> Result<BTreeMap<Quality, Rendition>, Refusal> {
    let refused = Refusal::Size { width, height };
    let short_side = width.min(height);
    let renditions = [(SMALL, 700_000), (LARGE, 2_800_000)].map(|(side, max_bitrate)| {
        let side = side.min(short_side) & !1;
        let quality = Quality::new(u16::try_from(side).ok()?);
        let scaled = |length: u32| {
            let scaled = u64::from(length) * u64::from(side) / u64::from(short_side).max(1);
            let scaled = u32::try_from(scaled).ok()? & !1;
            (1..=LONGEST_SIDE).contains(&scaled).then_some(scaled)
        };
        let rendition = Rendition {
            width: scaled(width)?,
            height: scaled(height)?,
            max_bitrate,
        };
        Some((quality, rendition))
    });
    // A small original gets the same size twice. The lower bitrate comes last, and it stays.
    let largest_first = renditions.into_iter().rev();
    largest_first.collect::<Option<_>>().ok_or(refused)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use proptest::prelude::*;
    use video_types::MOST_JOBS;

    use super::*;

    const TALK: Claims = Claims {
        stated_rate: Some(rate(30, 1)),
        average_rate: Some(rate(30, 1)),
        width: 1920,
        height: 1080,
        origin_micros: 0,
        picture_end_micros: 65_000_000,
        end_micros: 65_000_000,
        has_sound: true,
    };
    const LONGEST: i64 = LONGEST_VIDEO.as_micros() as i64;

    const fn rate(frames: u32, seconds: u32) -> Rate {
        Rate {
            frames: NonZeroU32::new(frames).unwrap(),
            seconds: NonZeroU32::new(seconds).unwrap(),
        }
    }

    /// The names and sizes of the renditions, and their highest bitrates in kbit/s.
    fn sizes(width: u32, height: u32) -> Vec<(u16, u32, u32, u32)> {
        let planned = renditions(width, height).unwrap().into_iter();
        let shown = planned.map(|(quality, rendition)| {
            let Rendition {
                width,
                height,
                max_bitrate,
            } = rendition;
            (quality.short_side(), width, height, max_bitrate / 1000)
        });
        shown.collect()
    }

    fn lasting(length: Duration) -> Claims {
        let end = length.as_micros() as i64;
        Claims {
            picture_end_micros: end,
            end_micros: end,
            ..TALK
        }
    }

    #[test]
    fn the_plan_of_a_talk() {
        let planned = plan(&TALK).unwrap();
        assert_eq!(planned.timing.frame_rate, FrameRate::Fps30);
        assert_eq!(planned.timing.frames_per_keyframe.get(), 60);
        assert_eq!(planned.timing.frames_per_segment().get(), 180);
        assert_eq!(planned.sound_bitrate, Some(128_000));
        let parts: Vec<_> = planned.parts().map(|part| part.frames).collect();
        assert_eq!(parts, [900, 900, 150]);
        let hour = plan(&lasting(Duration::from_secs(3600))).unwrap();
        assert_eq!(hour.job_count(), 241);
    }

    #[test]
    fn the_frame_rate_is_a_usual_one() {
        use FrameRate::{Fps23_976, Fps24, Fps25, Fps29_97, Fps30};
        for (stated, average, chosen) in [
            (Some(rate(30, 1)), Some(rate(2_997, 100)), Fps30),
            (Some(rate(60_000, 1_001)), Some(rate(1, 1)), Fps29_97),
            (Some(rate(24_000, 1_001)), None, Fps23_976),
            (Some(rate(48, 2)), None, Fps24),
            (Some(rate(50, 1)), None, Fps25),
            (Some(rate(120, 1)), None, Fps30),
            (Some(rate(300, 1)), Some(rate(495_000, 19_499)), Fps25),
            (Some(rate(1_000, 1)), Some(rate(5_994, 100)), Fps30),
            (Some(rate(15, 1)), Some(rate(15, 1)), Fps23_976),
            (Some(rate(19_001, 634)), Some(rate(19_001, 634)), Fps29_97),
            (Some(rate(u32::MAX, 1)), None, Fps30),
            (Some(rate(1, u32::MAX)), Some(rate(1, u32::MAX)), Fps23_976),
            (None, Some(rate(24, 1)), Fps24),
            (None, None, Fps30),
        ] {
            let claims = Claims {
                stated_rate: stated,
                average_rate: average,
                ..TALK
            };
            assert_eq!(frame_rate(&claims), chosen, "{stated:?}, {average:?}");
        }
    }

    #[test]
    fn a_picture_is_never_made_larger() {
        let both = [(360, 640, 360, 700), (720, 1280, 720, 2800)];
        assert_eq!(sizes(1920, 1080), both);
        assert_eq!(sizes(1280, 720), both);
        assert_eq!(
            sizes(1080, 1920),
            [(360, 360, 640, 700), (720, 720, 1280, 2800)]
        );
        assert_eq!(
            sizes(854, 480),
            [(360, 640, 360, 700), (480, 854, 480, 2800)]
        );
        assert_eq!(sizes(640, 360), [(360, 640, 360, 700)]);
        assert_eq!(sizes(641, 361), [(360, 638, 360, 700)]);
        assert_eq!(sizes(161, 91), [(90, 158, 90, 700)]);
        for (width, height) in [(0, 0), (640, 0), (1, 1), (100_000, 720), (u32::MAX, 2)] {
            let refused = renditions(width, height);
            assert_eq!(refused, Err(Refusal::Size { width, height }));
        }
    }

    #[test]
    fn a_short_rest_belongs_to_the_part_before_it() {
        for (frames, parts) in [
            (1, vec![1]),
            (59, vec![59]),
            (900, vec![900]),
            (901, vec![900]),
            (959, vec![900]),
            (960, vec![900, 60]),
            (1_859, vec![900, 900]),
        ] {
            let length = Duration::from_micros(frames * 1_000_000 / 30);
            let planned = plan(&lasting(length)).unwrap();
            let planned: Vec<_> = planned.parts().map(|part| part.frames).collect();
            assert_eq!(planned, parts, "{frames}");
        }
    }

    #[test]
    fn a_length_that_cannot_be_right_is_refused() {
        let ends = |picture_end_micros, end_micros| Claims {
            picture_end_micros,
            end_micros,
            ..TALK
        };
        let from = |origin_micros, end| Claims {
            origin_micros,
            ..ends(end, end)
        };
        for (claims, refusal) in [
            (ends(0, 0), Refusal::NoLength),
            (ends(-1, 5), Refusal::NoLength),
            (from(10, 10), Refusal::NoLength),
            (from(i64::MIN, i64::MAX), Refusal::NoLength),
            (from(0, LONGEST + 1), Refusal::TooLong),
            (from(-1, LONGEST), Refusal::TooLong),
            (from(0, i64::MAX), Refusal::TooLong),
            (ends(1_000_000, LONGEST + 1), Refusal::TooLong),
        ] {
            assert_eq!(plan(&claims), Err(refusal), "{claims:?}");
        }
        assert_eq!(
            Refusal::TooLong.to_string(),
            "the video is longer than 12 hours"
        );
        assert_eq!(plan(&from(0, LONGEST)).unwrap().job_count(), MOST_JOBS);
        assert!(plan(&from(-LONGEST, 0)).is_ok());
    }

    fn some_rate() -> impl Strategy<Value = Option<Rate>> {
        let usual = prop::sample::select(FrameRate::ALL.to_vec());
        let usual = (usual, 1..5_u32).prop_map(|(usual, times)| {
            let (frames, seconds) = usual.fraction();
            rate(frames * times, seconds)
        });
        let any = (1..=u32::MAX, 1..=u32::MAX).prop_map(|(frames, seconds)| rate(frames, seconds));
        prop::option::of(prop_oneof![usual, any])
    }

    fn some_time() -> impl Strategy<Value = i64> {
        prop_oneof![
            4 => 0..LONGEST,
            2 => LONGEST - 40_000_000..=LONGEST + 1_000_000,
            1 => any::<i64>(),
        ]
    }

    prop_compose! {
        fn some_claims()(
            stated_rate in some_rate(),
            average_rate in some_rate(),
            width in prop_oneof![1..5_000_u32, any::<u32>()],
            height in prop_oneof![1..5_000_u32, any::<u32>()],
            origin_micros in prop_oneof![Just(0), -50_000..10_000_000_i64, any::<i64>()],
            picture_end_micros in some_time(),
            end_micros in some_time(),
            has_sound: bool,
        ) -> Claims {
            Claims {
                stated_rate,
                average_rate,
                width,
                height,
                origin_micros,
                picture_end_micros,
                end_micros,
                has_sound,
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2_000))]

        #[test]
        fn a_plan_fits_what_the_file_claims(claims in some_claims()) {
            let Ok(planned) = plan(&claims) else {
                return Ok(());
            };
            prop_assert!(planned.job_count() <= MOST_JOBS);

            let mut next = 0;
            for part in planned.parts() {
                prop_assert_eq!(part.first_frame, next);
                prop_assert_eq!(part.is_last, part.number + 1 == planned.part_count());
                next += part.frames;
            }
            prop_assert_eq!(next, planned.frames.get());

            let keyframe = planned.timing.frames_per_keyframe.get();
            let last = planned.parts().last().unwrap();
            prop_assert!(last.number == 0 || last.frames >= keyframe);

            let (frames, seconds) = planned.timing.frame_rate.fraction();
            let length = (claims.picture_end_micros - claims.origin_micros) as f64 / 1e6;
            let claimed = length * f64::from(frames) / f64::from(seconds);
            let missing = claimed - f64::from(planned.frames.get());
            prop_assert!((-1.0..=f64::from(keyframe)).contains(&missing), "{}", missing);

            let short_side = claims.width.min(claims.height);
            for (quality, rendition) in &planned.renditions {
                let Rendition { width, height, .. } = *rendition;
                prop_assert_eq!(u32::from(quality.short_side()), width.min(height));
                prop_assert!(width % 2 == 0 && height % 2 == 0);
                prop_assert!(width <= claims.width && height <= claims.height);
                let scale = f64::from(quality.short_side()) / f64::from(short_side);
                for (scaled, original) in [(width, claims.width), (height, claims.height)] {
                    let lost = f64::from(original) * scale - f64::from(scaled);
                    prop_assert!((-0.001..2.0).contains(&lost), "{}", lost);
                }
            }
            let largest = planned.renditions.last_key_value().unwrap().0.short_side();
            prop_assert_eq!(u32::from(largest), short_side.min(720) & !1);
        }
    }
}
