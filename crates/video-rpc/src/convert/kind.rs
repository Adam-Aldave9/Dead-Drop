use video_types::{AudioFormat, FileKind, ImageFormat, VideoFormat};

use crate::{Malformed, proto};

impl From<FileKind> for proto::FileKind {
    fn from(kind: FileKind) -> Self {
        match kind {
            FileKind::Video(VideoFormat::Mp4) => Self::VideoMp4,
            FileKind::Video(VideoFormat::QuickTime) => Self::VideoQuickTime,
            FileKind::Video(VideoFormat::Matroska) => Self::VideoMatroska,
            FileKind::Video(VideoFormat::WebM) => Self::VideoWebM,
            FileKind::Audio(AudioFormat::Mp3) => Self::AudioMp3,
            FileKind::Audio(AudioFormat::M4a) => Self::AudioM4a,
            FileKind::Audio(AudioFormat::Flac) => Self::AudioFlac,
            FileKind::Audio(AudioFormat::Ogg) => Self::AudioOgg,
            FileKind::Audio(AudioFormat::Wav) => Self::AudioWav,
            FileKind::Image(ImageFormat::Png) => Self::ImagePng,
            FileKind::Image(ImageFormat::Jpeg) => Self::ImageJpeg,
            FileKind::Image(ImageFormat::Gif) => Self::ImageGif,
            FileKind::Image(ImageFormat::WebP) => Self::ImageWebP,
            FileKind::Image(ImageFormat::Avif) => Self::ImageAvif,
            FileKind::Other => Self::Other,
        }
    }
}

impl TryFrom<proto::FileKind> for FileKind {
    type Error = Malformed;

    fn try_from(kind: proto::FileKind) -> Result<Self, Malformed> {
        Ok(match kind {
            proto::FileKind::Unspecified => return Err(Malformed::Missing("kind")),
            proto::FileKind::Other => Self::Other,
            proto::FileKind::VideoMp4 => Self::Video(VideoFormat::Mp4),
            proto::FileKind::VideoQuickTime => Self::Video(VideoFormat::QuickTime),
            proto::FileKind::VideoMatroska => Self::Video(VideoFormat::Matroska),
            proto::FileKind::VideoWebM => Self::Video(VideoFormat::WebM),
            proto::FileKind::AudioMp3 => Self::Audio(AudioFormat::Mp3),
            proto::FileKind::AudioM4a => Self::Audio(AudioFormat::M4a),
            proto::FileKind::AudioFlac => Self::Audio(AudioFormat::Flac),
            proto::FileKind::AudioOgg => Self::Audio(AudioFormat::Ogg),
            proto::FileKind::AudioWav => Self::Audio(AudioFormat::Wav),
            proto::FileKind::ImagePng => Self::Image(ImageFormat::Png),
            proto::FileKind::ImageJpeg => Self::Image(ImageFormat::Jpeg),
            proto::FileKind::ImageGif => Self::Image(ImageFormat::Gif),
            proto::FileKind::ImageWebP => Self::Image(ImageFormat::WebP),
            proto::FileKind::ImageAvif => Self::Image(ImageFormat::Avif),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_kind_survives_the_trip() {
        let mut kinds = 0;
        for number in 1.. {
            let Ok(sent) = proto::FileKind::try_from(number) else {
                break;
            };
            let kind = FileKind::try_from(sent).unwrap();
            assert_eq!(proto::FileKind::from(kind), sent);
            kinds += 1;
        }
        assert_eq!(kinds, 15);
        let nothing = FileKind::try_from(proto::FileKind::Unspecified);
        assert_eq!(nothing, Err(Malformed::Missing("kind")));
    }
}
