//! The name under which a browser saves a video. Titles can hold anything, so none of a title gets
//! into the header or onto a disk unchecked.

/// In bytes, without the ending. Most disks take 255, and browsers add to a name while they save.
const LONGEST_NAME: usize = 120;

/// Clients name some types differently.
const ENDINGS: [(&str, &str); 14] = [
    ("video/3gpp", "3gp"),
    ("video/avi", "avi"),
    ("video/matroska", "mkv"),
    ("video/mp2t", "ts"),
    ("video/mp4", "mp4"),
    ("video/mpeg", "mpg"),
    ("video/ogg", "ogv"),
    ("video/quicktime", "mov"),
    ("video/webm", "webm"),
    ("video/x-flv", "flv"),
    ("video/x-m4v", "m4v"),
    ("video/x-matroska", "mkv"),
    ("video/x-ms-wmv", "wmv"),
    ("video/x-msvideo", "avi"),
];

/// The value of a Content-Disposition header. It is always printable ASCII.
pub(crate) fn attachment(title: &str, media_type: &str) -> String {
    let ending = ending(media_type);
    let name = format!("{}.{ending}", name(title, ending));
    // Some browsers read a percent sign in the plain name as the start of an escaped byte.
    let is_plain = |letter: char| letter.is_ascii() && letter != '%';
    let plain = name.replace(|letter| !is_plain(letter), "_");
    if plain == name {
        format!("attachment; filename=\"{plain}\"")
    } else {
        let exact = escaped(&name);
        format!("attachment; filename=\"{plain}\"; filename*=UTF-8''{exact}")
    }
}

/// Decides what opens the file, so it never comes from the title.
fn ending(media_type: &str) -> &'static str {
    let media_type = without_parameters(media_type);
    let mut endings = ENDINGS.into_iter();
    endings
        .find(|(known, _)| known.eq_ignore_ascii_case(media_type))
        .map_or("bin", |(_, ending)| ending)
}

pub(crate) fn without_parameters(media_type: &str) -> &str {
    let (media_type, _parameters) = media_type.split_once(';').unwrap_or((media_type, ""));
    media_type.trim()
}

fn name(title: &str, ending: &str) -> String {
    let safe = title.replace(is_unsafe, "_");
    let name = without_ending(safe.trim_end_matches(is_space_or_dot), ending);
    let name = &name[..name.floor_char_boundary(LONGEST_NAME)];
    match name.trim_matches(is_space_or_dot) {
        "" => "video".to_owned(),
        name => name.to_owned(),
    }
}

/// Whether some system does not take the character in a file name, or shows the name wrongly.
fn is_unsafe(letter: char) -> bool {
    let ends_or_turns_a_line = matches!(
        letter,
        '\u{61c}' | '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}'
    );
    letter.is_control() || ends_or_turns_a_line || r#"/\:*?"<>|"#.contains(letter)
}

/// A dot at the start of a name hides the file, and Windows drops one at the end.
fn is_space_or_dot(letter: char) -> bool {
    letter == '.' || letter.is_whitespace()
}

fn without_ending<'a>(name: &'a str, ending: &str) -> &'a str {
    match name.rsplit_once('.') {
        Some((stem, last)) if last.eq_ignore_ascii_case(ending) => stem,
        Some(_) | None => name,
    }
}

/// As RFC 8187 wants it.
fn escaped(name: &str) -> String {
    let bytes = name.bytes().map(|byte| match byte {
        b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
            char::from(byte).to_string()
        }
        _ => format!("%{byte:02X}"),
    });
    bytes.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[track_caller]
    fn assert_plain(title: &str, media_type: &str, name: &str) {
        let expected = format!("attachment; filename=\"{name}\"");
        assert_eq!(attachment(title, media_type), expected, "{title:?}");
    }

    #[test]
    fn a_plain_title_becomes_the_name() {
        assert_plain("My talk", "video/mp4", "My talk.mp4");
        assert_plain(
            "Part 1.5, v2 (final)",
            "video/webm",
            "Part 1.5, v2 (final).webm",
        );
        assert_plain("It's 5 o'clock; go", "video/ogg", "It's 5 o'clock; go.ogv");
    }

    #[test]
    fn any_other_title_is_sent_twice() {
        for (title, expected) in [
            (
                "Größe \"2\"",
                "filename=\"Gr__e _2_.mp4\"; filename*=UTF-8''Gr%C3%B6%C3%9Fe%20_2_.mp4",
            ),
            (
                "講演",
                "filename=\"__.mp4\"; filename*=UTF-8''%E8%AC%9B%E6%BC%94.mp4",
            ),
            (
                "100%41",
                "filename=\"100_41.mp4\"; filename*=UTF-8''100%2541.mp4",
            ),
            (
                "a'b é",
                "filename=\"a'b _.mp4\"; filename*=UTF-8''a%27b%20%C3%A9.mp4",
            ),
        ] {
            let header = attachment(title, "video/mp4");
            assert_eq!(header, format!("attachment; {expected}"), "{title:?}");
        }
    }

    #[test]
    fn a_title_cannot_leave_the_header_or_the_folder() {
        assert_plain(
            "x\r\nSet-Cookie: a=b",
            "video/quicktime",
            "x__Set-Cookie_ a=b.mov",
        );
        assert_plain("../../etc/passwd", "video/webm", "_.._etc_passwd.webm");
        assert_plain("C:\\Windows\\a", "video/mp4", "C__Windows_a.mp4");
        assert_plain(
            "a\"; filename=\"b.exe",
            "video/mp4",
            "a_; filename=_b.exe.mp4",
        );
        assert_plain("a\0b\x1b\x7f", "video/mp4", "a_b__.mp4");
        assert_plain("photo\u{202e}4pm.exe", "video/mp4", "photo_4pm.exe.mp4");
    }

    #[test]
    fn a_name_is_never_empty_or_hidden() {
        for title in ["", " ", ".", "..", " . . ", ".mp4", "\u{3000}\u{a0}"] {
            assert_plain(title, "video/mp4", "video.mp4");
        }
        assert_plain(".hidden", "video/mp4", "hidden.mp4");
        assert_plain(" ends with a dot. ", "video/mp4", "ends with a dot.mp4");
    }

    #[test]
    fn only_the_media_type_decides_the_ending() {
        assert_plain("Talk.mp4", "video/mp4", "Talk.mp4");
        assert_plain("Talk.MP4 ", "video/mp4", "Talk.mp4");
        assert_plain("Talk.mov", "video/mp4", "Talk.mov.mp4");
        assert_plain("Talk", "Video/MP4 ; codecs=avc1", "Talk.mp4");
        for media_type in [
            "",
            "text/html",
            "video/unheard-of",
            "application/x-msdownload",
        ] {
            assert_plain("invoice.exe", media_type, "invoice.exe.bin");
        }
    }

    #[test]
    fn a_long_title_is_cut_between_two_characters() {
        for (letter, count) in [("a", 120), ("é", 60), ("講", 40), ("🎬", 30)] {
            // The first one moves the others off the boundary.
            for start in ["", "x"] {
                let title = format!("{start}{}", letter.repeat(300));
                let name = name(&title, "mp4");
                assert!(name.len() <= LONGEST_NAME, "{name}");
                let expected = count - start.len();
                assert_eq!(name, format!("{start}{}", letter.repeat(expected)));
            }
        }
        let title = format!("{}. x", "a".repeat(LONGEST_NAME - 1));
        assert_eq!(name(&title, "mp4"), "a".repeat(LONGEST_NAME - 1));
    }

    #[test]
    fn every_character_makes_a_valid_header() {
        let letters: Vec<char> = ('\0'..=char::MAX).collect();
        // So few that even the longest ones are not cut off.
        for letters in letters.chunks(29) {
            let title = format!("a{}b", String::from_iter(letters));
            let header = attachment(&title, "video/mp4");
            let is_printable = header.bytes().all(|byte| matches!(byte, b' '..=b'~'));
            assert!(is_printable, "{title:?}: {header:?}");
            let plain = header.strip_prefix("attachment; filename=\"a").unwrap();
            let (plain, exact) = plain.split_once("b.mp4\"").unwrap();
            assert_eq!(plain.len(), letters.len(), "{title:?}: {header}");
            assert!(
                !plain.contains(['"', '\\', '/', '%']),
                "{title:?}: {header}"
            );
            assert!(!exact.contains('"'), "{title:?}: {header}");
        }
    }
}
