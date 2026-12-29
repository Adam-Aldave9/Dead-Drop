//! What a file is, by its first bytes. The signatures are those of the WHATWG standard for MIME
//! sniffing and some more, but weak ones need a claim that fits, and any brand of MP4 counts.

use serde::{Deserialize, Serialize};

/// Bytes after these never matter.
const LOOKED_AT: usize = 4 * 1024;

/// It never changes once the file is saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileKind {
    /// Only what a worker can open.
    Video(VideoFormat),
    Audio(AudioFormat),
    Image(ImageFormat),
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VideoFormat {
    Mp4,
    QuickTime,
    Matroska,
    WebM,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AudioFormat {
    Mp3,
    M4a,
    Flac,
    Ogg,
    Wav,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ImageFormat {
    Png,
    Jpeg,
    Gif,
    WebP,
    Avif,
}

impl FileKind {
    pub fn is_video(self) -> bool {
        match self {
            Self::Video(_) => true,
            Self::Audio(_) | Self::Image(_) | Self::Other => false,
        }
    }

    /// `declared` is the media type that the client claims. It counts only where the bytes allow two
    /// answers, and alone it never makes media out of anything.
    pub fn recognize(start: &[u8], declared: &str) -> Self {
        let start = start.get(..LOOKED_AT).unwrap_or(start);
        let claims = |wanted: &str| {
            let declared = declared.split_once('/');
            declared.is_some_and(|(group, _)| group.trim().eq_ignore_ascii_case(wanted))
        };
        match [0, 4, 8, 12].map(|at| start.get(at..at + 4).unwrap_or_default()) {
            [_, b"ftyp", brand, _] => by_brand(start, brand, claims("audio")),
            [b"\x1a\x45\xdf\xa3", ..] => by_doc_type(start),
            [b"RIFF", _, b"WAVE", _] => Self::Audio(AudioFormat::Wav),
            [b"RIFF", _, b"WEBP", [b'V', b'P', ..]] => Self::Image(ImageFormat::WebP),
            [b"fLaC", ..] => Self::Audio(AudioFormat::Flac),
            [b"OggS", [0, ..], ..] if !claims("video") => Self::Audio(AudioFormat::Ogg),
            [[b'I', b'D', b'3', 2..=4], ..] => Self::Audio(AudioFormat::Mp3),
            [b"\x89PNG", b"\r\n\x1a\n", ..] => Self::Image(ImageFormat::Png),
            [b"GIF8", [b'7' | b'9', b'a', ..], ..] => Self::Image(ImageFormat::Gif),
            [[0xff, 0xd8, 0xff, _], ..] => Self::Image(ImageFormat::Jpeg),
            [[0xff, second, third, _], ..] if claims("audio") && is_mp3(*second, *third) => {
                Self::Audio(AudioFormat::Mp3)
            }
            [
                _,
                b"moov" | b"mdat" | b"wide" | b"free" | b"skip" | b"pnot",
                ..,
            ] if claims("video") => Self::Video(VideoFormat::QuickTime),
            _ => Self::Other,
        }
    }

    /// What a gateway sends the file as, whatever the client declared.
    pub const fn media_type(self) -> &'static str {
        match self {
            Self::Video(VideoFormat::Mp4) => "video/mp4",
            Self::Video(VideoFormat::QuickTime) => "video/quicktime",
            Self::Video(VideoFormat::Matroska) => "video/x-matroska",
            Self::Video(VideoFormat::WebM) => "video/webm",
            Self::Audio(AudioFormat::Mp3) => "audio/mpeg",
            Self::Audio(AudioFormat::M4a) => "audio/mp4",
            Self::Audio(AudioFormat::Flac) => "audio/flac",
            Self::Audio(AudioFormat::Ogg) => "audio/ogg",
            Self::Audio(AudioFormat::Wav) => "audio/wav",
            Self::Image(ImageFormat::Png) => "image/png",
            Self::Image(ImageFormat::Jpeg) => "image/jpeg",
            Self::Image(ImageFormat::Gif) => "image/gif",
            Self::Image(ImageFormat::WebP) => "image/webp",
            Self::Image(ImageFormat::Avif) => "image/avif",
            Self::Other => "application/octet-stream",
        }
    }

    /// The endings that names of such files have, the usual one first. Any other file has none.
    pub const fn endings(self) -> &'static [&'static str] {
        match self {
            Self::Video(VideoFormat::Mp4) => &["mp4", "m4v", "3gp", "3g2"],
            Self::Video(VideoFormat::QuickTime) => &["mov", "qt"],
            Self::Video(VideoFormat::Matroska) => &["mkv", "mk3d", "mka"],
            Self::Video(VideoFormat::WebM) => &["webm", "weba"],
            Self::Audio(AudioFormat::Mp3) => &["mp3"],
            Self::Audio(AudioFormat::M4a) => &["m4a", "m4b", "m4r", "mp4", "3gp", "3g2"],
            Self::Audio(AudioFormat::Flac) => &["flac"],
            Self::Audio(AudioFormat::Ogg) => &["ogg", "oga", "opus", "spx"],
            Self::Audio(AudioFormat::Wav) => &["wav", "wave"],
            Self::Image(ImageFormat::Png) => &["png", "apng"],
            Self::Image(ImageFormat::Jpeg) => &["jpg", "jpeg", "jpe", "jfif"],
            Self::Image(ImageFormat::Gif) => &["gif"],
            Self::Image(ImageFormat::WebP) => &["webp"],
            Self::Image(ImageFormat::Avif) => &["avif", "avifs"],
            Self::Other => &[],
        }
    }
}

/// Only the main brand decides between video and sound. Films from iTunes also name the brand for
/// sound, as one more that they are compatible with.
fn by_brand(start: &[u8], brand: &[u8], claims_audio: bool) -> FileKind {
    let Some(compatible) = compatible_brands(start) else {
        return FileKind::Other;
    };
    match brand {
        b"qt  " => FileKind::Video(VideoFormat::QuickTime),
        b"M4A " | b"M4B " => FileKind::Audio(AudioFormat::M4a),
        b"avif" | b"avis" => FileKind::Image(ImageFormat::Avif),
        // HEIF, the family of HEIC. AVIF belongs to it, too.
        b"heic" | b"heix" | b"heim" | b"heis" | b"hevc" | b"hevx" | b"hevm" | b"hevs" | b"avci"
        | b"avcs" | b"mif1" | b"mif2" | b"mif3" | b"msf1" => {
            let (compatible, _) = compatible.as_chunks();
            if compatible.contains(b"avif") || compatible.contains(b"avis") {
                FileKind::Image(ImageFormat::Avif)
            } else {
                FileKind::Other
            }
        }
        _ if claims_audio => FileKind::Audio(AudioFormat::M4a),
        _ => FileKind::Video(VideoFormat::Mp4),
    }
}

/// `None` if the box that they are in is broken, or goes on after the bytes that are looked at.
fn compatible_brands(start: &[u8]) -> Option<&[u8]> {
    let size = u32::from_be_bytes(*start.first_chunk()?);
    start.get(16..usize::try_from(size).ok()?)
}

fn by_doc_type(start: &[u8]) -> FileKind {
    match doc_type(start) {
        Some(b"matroska") => FileKind::Video(VideoFormat::Matroska),
        Some(b"webm") => FileKind::Video(VideoFormat::WebM),
        Some(_) | None => FileKind::Other,
    }
}

/// An EBML header is a list of elements. Each has an ID, a size and so many bytes.
fn doc_type(start: &[u8]) -> Option<&[u8]> {
    const DOC_TYPE: u64 = 0x282;
    let (_, header) = start.split_at_checked(4)?;
    let (_, mut elements) = ebml_number(header)?;
    loop {
        let (id, rest) = ebml_number(elements)?;
        let (size, rest) = ebml_number(rest)?;
        let (value, rest) = rest.split_at_checked(usize::try_from(size).ok()?)?;
        if id == DOC_TYPE {
            return value.split(|byte| *byte == 0).next();
        }
        elements = rest;
    }
}

/// The zeros before the first one of its bits say how many more bytes a number has. Returns what
/// comes after it, too.
fn ebml_number(bytes: &[u8]) -> Option<(u64, &[u8])> {
    let (first, rest) = bytes.split_first()?;
    let more = first.leading_zeros();
    let first = first & 0x7f_u8.checked_shr(more)?;
    let (others, rest) = rest.split_at_checked(more as usize)?;
    let number = others.iter().fold(u64::from(first), |number, byte| {
        number << 8 | u64::from(*byte)
    });
    Some((number, rest))
}

/// Whether the second and third byte of a frame fit MPEG audio of layer 3.
const fn is_mp3(second: u8, third: u8) -> bool {
    let is_layer_3 = second & 0b1110_0110 == 0b1110_0010;
    let has_version = second & 0b0001_1000 != 0b0000_1000;
    let has_bitrate = !matches!(third >> 4, 0 | 15);
    let has_sample_rate = third & 0b0000_1100 != 0b0000_1100;
    is_layer_3 && has_version && has_bitrate && has_sample_rate
}
