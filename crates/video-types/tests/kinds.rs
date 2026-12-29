use proptest::{prelude::*, sample::select};
use video_types::{
    AudioFormat::{Flac, M4a, Mp3, Ogg, Wav},
    FileKind::{self, Audio, Image, Other, Video},
    ImageFormat::{Avif, Gif, Jpeg, Png, WebP},
    VideoFormat::{Matroska, Mp4, QuickTime, WebM},
};

/// The start of a real file, how many of its bytes are needed, a declared type and the kind.
type Header = (&'static [u8], usize, &'static str, FileKind);

/// Most were made by FFmpeg 7.1.
const HEADERS: [Header; 25] = [
    (
        b"\0\0\0\x20ftypisom\0\0\x02\0isomiso2avc1mp41\0\0\0\x08free",
        32,
        "",
        Video(Mp4),
    ),
    (
        b"\0\0\0\x20ftypM4V \0\0\x02\0M4V isomiso2avc1\0\0\0\x08free",
        32,
        "video/x-m4v",
        Video(Mp4),
    ),
    (
        b"\0\0\0\x20ftyp3gp6\0\0\x01\x003gp6isomiso2avc1\0\0\0\x08free",
        32,
        "video/3gpp",
        Video(Mp4),
    ),
    (
        b"\0\0\0\x1cftypiso5\0\0\x02\0iso5iso6mp41\0\0\x03\x10moov",
        28,
        "",
        Video(Mp4),
    ),
    (
        b"\0\0\0\x14ftypqt  \0\0\x02\0qt  \0\0\0\x08wide",
        20,
        "",
        Video(QuickTime),
    ),
    (
        b"\0\0\0\x08wide\0\0\x07\x84mdat",
        8,
        "video/quicktime",
        Video(QuickTime),
    ),
    (
        b"\x1a\x45\xdf\xa3\xa3\x42\x86\x81\x01\x42\xf7\x81\x01\x42\xf2\x81\x04\x42\xf3\x81\x08\
          \x42\x82\x88matroska\x42\x87\x81\x04\x42\x85\x81\x02\x18\x53\x80\x67",
        32,
        "",
        Video(Matroska),
    ),
    (
        b"\x1a\x45\xdf\xa3\x9f\x42\x86\x81\x01\x42\xf7\x81\x01\x42\xf2\x81\x04\x42\xf3\x81\x08\
          \x42\x82\x84webm\x42\x87\x81\x02\x42\x85\x81\x02\x18\x53\x80\x67",
        28,
        "",
        Video(WebM),
    ),
    (
        b"ID3\x04\0\0\0\0\0\x22TSSE\0\0\0\x0e\0\0\x03Lavf",
        4,
        "",
        Audio(Mp3),
    ),
    (b"\xff\xfb\x50\xc4\0\x0a", 4, "audio/mpeg", Audio(Mp3)),
    (b"\xff\xf3\x40\xc4\0\x14", 4, "audio/mp3", Audio(Mp3)),
    (
        b"\0\0\0\x1cftypM4A \0\0\x02\0M4A isomiso2\0\0\0\x08free",
        28,
        "",
        Audio(M4a),
    ),
    (
        b"\0\0\0\x1cftypM4B \0\0\x02\0M4B isomiso2\0\0\0\x08free",
        28,
        "",
        Audio(M4a),
    ),
    (b"fLaC\0\0\0\x22\x12\0\x12\0", 4, "", Audio(Flac)),
    (
        b"OggS\0\x02\0\0\0\0\0\0\0\0\x58\x2b\x2f\x10",
        8,
        "",
        Audio(Ogg),
    ),
    (b"RIFF\xce\x58\x01\0WAVEfmt \x10\0\0\0", 12, "", Audio(Wav)),
    (b"\x89PNG\r\n\x1a\n\0\0\0\x0dIHDR", 8, "", Image(Png)),
    (b"\xff\xd8\xff\xe0\0\x10JFIF\0\x01", 4, "", Image(Jpeg)),
    (b"\xff\xd8\xff\xe1\x2c\xceExif\0\0", 4, "", Image(Jpeg)),
    (b"GIF89a\x40\0\x40\0\xf7\x1f", 8, "", Image(Gif)),
    (b"GIF87a\x40\0\x40\0\xf7\x1f", 8, "", Image(Gif)),
    (b"RIFF\x2a\x03\0\0WEBPVP8 \x1e\x03\0\0", 16, "", Image(WebP)),
    (
        b"\0\0\0\x20ftypavif\0\0\0\0avifmif1miafMA1A\0\0\0\xf9meta",
        32,
        "",
        Image(Avif),
    ),
    (
        b"\0\0\0\x2cftypavis\0\0\0\0avisavifmsf1iso8mif1miafMA1A\0\0\0\xf9meta",
        44,
        "",
        Image(Avif),
    ),
    (
        b"\0\0\0\x20ftypmif1\0\0\0\0mif1avifmiafMA1B\0\0\0\xf9meta",
        32,
        "",
        Image(Avif),
    ),
];

const CLAIMS: [&str; 7] = [
    "",
    "text/html",
    "application/octet-stream",
    "video/mp4",
    "video/quicktime",
    "audio/mpeg",
    "image/png",
];

#[test]
fn a_file_is_recognized_once_its_whole_signature_is_there() {
    for (header, needed, declared, kind) in HEADERS {
        for length in 0..=header.len() {
            let expected = if length < needed { Other } else { kind };
            let start = &header[..length];
            let found = FileKind::recognize(start, declared);
            assert_eq!(found, expected, "{:?}", start.escape_ascii().to_string());
        }
    }
}

#[test]
fn anything_else_is_other_whatever_the_client_claims() {
    let files: [&[u8]; 32] = [
        b"",
        b"<!DOCTYPE html><script>alert(1)</script>",
        b" \n\t <html><script>alert(1)</script>",
        b"\xef\xbb\xbf<!DOCTYPE html>",
        b"\xff\xfe<\0h\0t\0m\0l\0>\0",
        b"<svg xmlns=\"http://www.w3.org/2000/svg\" onload=\"alert(1)\"/>",
        b"<?xml version=\"1.0\"?><svg/>",
        b"%PDF-1.7\n%\xe2\xe3\xcf\xd3",
        b"PK\x03\x04\x0a\0\0\0\0\0",
        b"#!/bin/sh\nrm -rf /",
        b"MZ\x90\0\x03\0\0\0",
        b"\0\0\0\x24ftypheic\0\0\0\0mif1MiPrmiafMiHBheic\0\0\x01\x85meta",
        b"\0\0\0\x18ftypmif1\0\0\0\0mif1heic\0\0\x01\x85meta",
        b"RIFF\x1e\x28\0\0AVI LIST\xc8\x12\0\0hdrl",
        b"RIFF\x1e\x28\0\0WEBPnone",
        b"RIFF\x1e\x28\0\0ACONanih",
        b"\0\0\x01\xba\x21\0\x01\0\x01",
        b"FORM\0\x01\x58\xb6AIFFCOMM",
        b"MM\0\x2a\0\x03\x02\x60",
        b"\0\0\0\x0cjP  \x0d\x0a\x87\x0a\0\0\0\x14ftypjp2 ",
        b"\x1a\x45\xdf\xa3\x87\x42\x82\x84webX\x42\x87\x81\x04",
        b"\x1a\x45\xdf\xa3\x87\x42\x82\x85webmx\x42\x87\x81\x04",
        b"\x1a\x45\xdf\xa3\x84\x42\x86\x81\x01\x18\x53\x80\x67\x01\xff\xff\xff\xff\xff\xff\xffwebm",
        b"\x1a\x45\xdf\xa3\0\0\0\0\0\0\0\0\0\x42\x82\x84webm",
        // AAC, MPEG audio of layer 2, and layer 3 with a version, a bitrate and a sample rate that
        // do not exist.
        b"\xff\xf1\x50\x40\x21\x3f",
        b"\xff\xfd\xe0\xc4\xec\xcc",
        b"\xff\xeb\x50\xc4\0\x0a",
        b"\xff\xfb\xf0\xc4\0\x0a",
        b"\xff\xfb\x5c\xc4\0\x0a",
        b"ID3 is a way to describe a song",
        b"OggS is how every page of such a file begins",
        b"GIF88a, fLac and RIFFs",
    ];
    for file in files {
        for declared in CLAIMS {
            let found = FileKind::recognize(file, declared);
            assert_eq!(
                found,
                Other,
                "{declared}: {:?}",
                file.escape_ascii().to_string()
            );
        }
    }
}

#[test]
fn a_claim_counts_only_where_the_bytes_allow_two_answers() {
    let mp4 = b"\0\0\0\x18ftypmp42\0\0\0\0mp42isom";
    let sound = b"\0\0\0\x18ftypM4A \0\0\0\0M4A isom";
    let film_from_itunes = b"\0\0\0\x20ftypM4V \0\0\0\x01M4V M4A mp42isom";
    let quicktime = b"\0\0\0\x14ftypqt  \0\0\x02\0qt  ";
    let old_quicktime = b"\0\0\x07\x84moov\0\0\0\x6cmvhd";
    let ogg = b"OggS\0\x02\0\0";
    let frame = b"\xff\xfb\x50\xc4";
    let png = b"\x89PNG\r\n\x1a\n";
    let cases: [(&[u8], &str, FileKind); 27] = [
        (mp4, "", Video(Mp4)),
        (mp4, "text/html", Video(Mp4)),
        (mp4, "audio/mp4", Audio(M4a)),
        (mp4, " Audio/3GPP; codecs=samr", Audio(M4a)),
        (mp4, "audio", Video(Mp4)),
        (mp4, "audiobook/mp4", Video(Mp4)),
        (sound, "video/mp4", Audio(M4a)),
        (film_from_itunes, "", Video(Mp4)),
        (quicktime, "audio/mp4", Video(QuickTime)),
        (old_quicktime, "video/mp4", Video(QuickTime)),
        (old_quicktime, "VIDEO/QuickTime", Video(QuickTime)),
        (old_quicktime, "", Other),
        (old_quicktime, "audio/mp4", Other),
        (old_quicktime, "application/octet-stream", Other),
        (ogg, "", Audio(Ogg)),
        (ogg, "application/ogg", Audio(Ogg)),
        (ogg, "video/ogg", Other),
        (frame, "audio/mpeg", Audio(Mp3)),
        (frame, "", Other),
        (frame, "video/mpeg", Other),
        (png, "text/html", Image(Png)),
        (png, "video/mp4", Image(Png)),
        (png, "audio/mpeg", Image(Png)),
        (b"plain text", "image/png", Other),
        (b"plain text", "audio/mpeg", Other),
        (b"plain text", "video/mp4", Other),
        (b"", "video/mp4", Other),
    ];
    for (start, declared, expected) in cases {
        let found = FileKind::recognize(start, declared);
        assert_eq!(
            found,
            expected,
            "{declared}: {:?}",
            start.escape_ascii().to_string()
        );
    }
}

#[test]
fn a_list_of_brands_can_fill_the_bytes_that_are_looked_at_but_not_more() {
    let file = |size: u32| {
        let mut file = size.to_be_bytes().to_vec();
        file.extend(b"ftypisom\0\0\x02\0");
        file.resize(8192, b' ');
        file
    };
    for (size, expected) in [
        (0, Other),
        (1, Other),
        (12, Other),
        (16, Video(Mp4)),
        (4096, Video(Mp4)),
        (4100, Other),
        (u32::MAX, Other),
    ] {
        assert_eq!(FileKind::recognize(&file(size), ""), expected, "{size}");
    }
}

#[test]
fn a_doc_type_can_be_padded_and_its_sizes_can_have_any_length() {
    for header in [
        &b"\x1a\x45\xdf\xa3\x8b\x42\x82\x88webm\0\0\0\0"[..],
        b"\x1a\x45\xdf\xa3\x01\0\0\0\0\0\0\x0e\x42\x82\x01\0\0\0\0\0\0\x04webm",
        b"\x1a\x45\xdf\xa3\x8c\xec\x82\0\0\x42\x82\x40\x04webm",
    ] {
        assert_eq!(FileKind::recognize(header, ""), Video(WebM));
    }
}

#[test]
fn each_kind_has_a_name_a_type_and_endings() {
    for (kind, json, media_type, usual_ending) in [
        (Video(Mp4), r#"{"video":"mp4"}"#, "video/mp4", "mp4"),
        (
            Video(QuickTime),
            r#"{"video":"quicktime"}"#,
            "video/quicktime",
            "mov",
        ),
        (
            Video(Matroska),
            r#"{"video":"matroska"}"#,
            "video/x-matroska",
            "mkv",
        ),
        (Video(WebM), r#"{"video":"webm"}"#, "video/webm", "webm"),
        (Audio(Mp3), r#"{"audio":"mp3"}"#, "audio/mpeg", "mp3"),
        (Audio(M4a), r#"{"audio":"m4a"}"#, "audio/mp4", "m4a"),
        (Audio(Flac), r#"{"audio":"flac"}"#, "audio/flac", "flac"),
        (Audio(Ogg), r#"{"audio":"ogg"}"#, "audio/ogg", "ogg"),
        (Audio(Wav), r#"{"audio":"wav"}"#, "audio/wav", "wav"),
        (Image(Png), r#"{"image":"png"}"#, "image/png", "png"),
        (Image(Jpeg), r#"{"image":"jpeg"}"#, "image/jpeg", "jpg"),
        (Image(Gif), r#"{"image":"gif"}"#, "image/gif", "gif"),
        (Image(WebP), r#"{"image":"webp"}"#, "image/webp", "webp"),
        (Image(Avif), r#"{"image":"avif"}"#, "image/avif", "avif"),
    ] {
        assert_eq!(serde_json::to_string(&kind).unwrap(), json);
        assert_eq!(serde_json::from_str::<FileKind>(json).unwrap(), kind);
        assert_eq!(kind.media_type(), media_type);
        assert_eq!(kind.endings().first(), Some(&usual_ending));
        for ending in kind.endings() {
            assert!(
                ending
                    .bytes()
                    .all(|letter| matches!(letter, b'a'..=b'z' | b'0'..=b'9'))
            );
        }
    }
    assert_eq!(serde_json::to_string(&Other).unwrap(), r#""other""#);
    assert_eq!(Other.media_type(), "application/octet-stream");
    assert!(Other.endings().is_empty());
}

fn claim() -> impl Strategy<Value = String> {
    prop_oneof![
        select(&CLAIMS[..]).prop_map(str::to_owned),
        "(video|audio|image|VIDEO| Audio)/.{0,10}",
        ".{0,20}",
    ]
}

/// A header, whole or cut off, with some bytes changed and others after it.
fn nearly_media() -> impl Strategy<Value = Vec<u8>> {
    let changes = prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 0..4);
    let rest = prop::collection::vec(any::<u8>(), 0..64);
    (select(&HEADERS[..]), 0..64_usize, changes, rest).prop_map(
        |((header, ..), length, changes, rest)| {
            let mut start = header[..length.min(header.len())].to_vec();
            start.extend(rest);
            for (at, byte) in changes {
                if !start.is_empty() {
                    let at = at.index(start.len());
                    start[at] = byte;
                }
            }
            start
        },
    )
}

proptest! {
    #[test]
    fn no_file_and_no_claim_causes_a_panic(
        start in prop_oneof![nearly_media(), prop::collection::vec(any::<u8>(), 0..64)],
        declared in claim(),
    ) {
        FileKind::recognize(&start, &declared);
    }

    #[test]
    fn bytes_after_the_first_4_kib_never_matter(
        start in nearly_media(),
        filler: u8,
        rest in prop::collection::vec(any::<u8>(), 0..64),
        box_size in prop::option::of(4080..4112_u32),
        declared in claim(),
    ) {
        let mut start = start;
        start.resize(4096, filler);
        if let Some(size) = box_size {
            start[..4].copy_from_slice(&size.to_be_bytes());
        }
        let kind = FileKind::recognize(&start, &declared);
        start.extend(rest);
        prop_assert_eq!(FileKind::recognize(&start, &declared), kind);
    }

    /// Even then no browser runs it, because it is sent as a video.
    #[test]
    fn text_in_angle_brackets_is_other_unless_it_claims_to_be_an_old_video(
        first in "<[ -~]{3}",
        second in "moov|mdat|wide|free|skip|pnot|ftyp|html|[ -~]{4}",
        rest in ".{0,64}",
        declared in claim(),
    ) {
        let is_box = ["moov", "mdat", "wide", "free", "skip", "pnot"].contains(&&*second);
        let claims_video = declared
            .split_once('/')
            .is_some_and(|(group, _)| group.trim().eq_ignore_ascii_case("video"));
        let expected = if is_box && claims_video { Video(QuickTime) } else { Other };
        let text = first + &second + &rest;
        prop_assert_eq!(FileKind::recognize(text.as_bytes(), &declared), expected);
    }
}
