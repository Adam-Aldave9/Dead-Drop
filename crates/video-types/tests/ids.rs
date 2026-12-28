use proptest::prelude::*;
use video_types::{ChunkId, TimeWindow, Timestamp, VideoId};

proptest! {
    #[test]
    fn an_id_survives_text_and_json(bytes: [u8; 32]) {
        let id = ChunkId::from_bytes(bytes);
        let text = id.to_string();
        prop_assert_eq!(text.parse::<ChunkId>().unwrap(), id);

        let json = serde_json::to_string(&id).unwrap();
        prop_assert_eq!(&json, &format!("\"{text}\""));
        prop_assert_eq!(serde_json::from_str::<ChunkId>(&json).unwrap(), id);
    }

    #[test]
    fn only_32_lower_case_hex_digits_are_a_video_id(text in "[0-9a-fA-Fg ]{30,34}|.{0,40}") {
        let valid = text.len() == 32 && text.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'));
        prop_assert_eq!(text.parse::<VideoId>().is_ok(), valid);
        prop_assert_eq!(serde_json::from_value::<VideoId>(text.into()).is_ok(), valid);
    }

    #[test]
    fn one_wrong_character_spoils_an_id(bytes: [u8; 16], at in 0..32_usize, wrong in "[^0-9a-f]") {
        let mut text = VideoId::from_bytes(bytes).to_string();
        text.replace_range(at..=at, &wrong);
        prop_assert!(text.parse::<VideoId>().is_err());
    }
}

#[test]
fn a_chunk_is_named_by_its_blake3_hash() {
    assert_eq!(
        ChunkId::of(b"").to_string(),
        "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
    );
}

#[test]
fn a_time_window_lasts_ten_seconds() {
    let windows = [0, 9_999, 10_000, 1_800_000_360_000, 1_800_000_369_999];
    let windows = windows.map(|millis| TimeWindow::of(Timestamp::from_millis(millis)).get());
    assert_eq!(windows, [0, 0, 1, 180_000_036, 180_000_036]);
}
