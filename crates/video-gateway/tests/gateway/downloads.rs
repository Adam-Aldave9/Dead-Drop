//! What a browser gets when it saves the file of a video.

use std::{sync::Arc, time::Duration};

use video_env::Env;
use video_events::{Faults, MemoryLog};
use video_types::{OwnerKey, PlaybackEvent, VideoId};

use crate::library::{
    Answer, KEY, NEW, SESSION, TALK, UNKNOWN, new_log, original, send, send_with, stored,
};

fn request(method: &str, video: VideoId, path: &str, more: &str) -> String {
    format!(
        "{method} /v1/videos/{video}/{path} HTTP/1.1\r\nhost: gateway\r\nconnection: close\r\n\
         {more}\r\n"
    )
}

async fn download(more: &str) -> Answer {
    send(request("GET", TALK, "download", more)).await
}

fn version() -> String {
    format!("\"{}\"", original().id())
}

#[track_caller]
fn assert_is_download(answer: &Answer) {
    let version = version();
    for (name, value) in [
        ("content-disposition", "attachment; filename=\"talk.mp4\""),
        ("content-type", "video/mp4"),
        ("x-content-type-options", "nosniff"),
        ("accept-ranges", "bytes"),
        ("cache-control", "no-store"),
        ("etag", &version),
    ] {
        assert_eq!(answer.header(name), Some(value), "{name}");
    }
}

#[tokio::test]
async fn a_download_has_a_name_and_a_version() {
    // One video is processed, and the other is not.
    for video in [TALK, NEW] {
        for (method, body) in [("GET", "data"), ("HEAD", "")] {
            let answer = send(request(method, video, "download", "")).await;
            assert_eq!((answer.status, &*answer.body), (200, body), "{method}");
            assert_eq!(answer.header("content-length"), Some("4"), "{method}");
            assert_is_download(&answer);
        }
    }
    let answer = send(request("GET", UNKNOWN, "download", "")).await;
    answer.assert_refused(404, "no such video");
}

#[tokio::test]
async fn a_download_goes_on_where_it_broke_off() {
    let version = version();
    for more in [String::new(), format!("if-range: {version}\r\n")] {
        let answer = download(&format!("range: bytes=1-\r\n{more}")).await;
        assert_eq!((answer.status, &*answer.body), (206, "ata"), "{more}");
        assert_eq!(answer.header("content-range"), Some("bytes 1-3/4"));
        assert_eq!(answer.header("content-length"), Some("3"));
        assert_is_download(&answer);
    }
    for other in ["\"other\"".to_owned(), format!("W/{version}")] {
        let answer = download(&format!("range: bytes=1-\r\nif-range: {other}\r\n")).await;
        assert_eq!((answer.status, &*answer.body), (200, "data"), "{other}");
        assert_is_download(&answer);
    }
    let answer = download("range: bytes=4-\r\n").await;
    answer.assert_refused(416, "outside the 4 bytes");
    assert_eq!(answer.header("content-range"), Some("bytes */4"));
}

#[tokio::test]
async fn a_key_makes_no_difference_to_a_download() {
    let other = OwnerKey::from_bytes([8; 16]);
    for key in [KEY.to_string(), other.to_string(), "09".to_owned()] {
        let answer = download(&format!("video-owner-key: {key}\r\n")).await;
        assert_eq!((answer.status, &*answer.body), (200, "data"));
        assert_is_download(&answer);
    }
}

#[tokio::test]
async fn a_download_from_the_first_byte_counts_once_and_as_no_view() {
    for more in [
        "",
        "range: bytes=0-\r\n",
        "range: bytes=0-1\r\n",
        "range: bytes=-9\r\n",
        "range: bytes=1-\r\nif-range: \"other\"\r\n",
    ] {
        let log = new_log();
        let more = format!("video-session: {SESSION}\r\n{more}");
        let answer = send_with(&log, request("GET", TALK, "download", &more)).await;
        assert!(answer.body.starts_with("da"), "{more}: {}", answer.body);
        let expected = [PlaybackEvent::Downloaded { video: TALK }];
        assert_eq!(stored(&log).await, expected, "{more}");
    }
}

#[tokio::test]
async fn nothing_else_counts_as_a_download() {
    let log = new_log();
    for (method, video, path, more, status) in [
        ("HEAD", TALK, "download", "", 200),
        ("HEAD", TALK, "download", "range: bytes=0-\r\n", 200),
        ("GET", TALK, "download", "range: bytes=1-\r\n", 206),
        ("GET", TALK, "download", "range: bytes=4-\r\n", 416),
        ("GET", UNKNOWN, "download", "", 404),
        ("GET", TALK, "original", "", 200),
    ] {
        let answer = send_with(&log, request(method, video, path, more)).await;
        assert_eq!(answer.status, status, "{method} {path} {more}");
    }
    assert_eq!(stored(&log).await, []);
}

#[tokio::test(start_paused = true)]
async fn a_download_does_not_notice_an_event_log_that_takes_nothing() {
    let stopped = new_log();
    stopped.stop();
    let losing = Faults {
        lost: 100,
        ..Faults::default()
    };
    let losing = Arc::new(MemoryLog::new(Env::real(), losing));
    let clock = Env::real().clock;
    for log in [stopped, losing] {
        let start = clock.instant();
        let answer = send_with(&log, request("GET", TALK, "download", "")).await;
        assert_eq!((answer.status, &*answer.body), (200, "data"));
        assert_is_download(&answer);
        assert_eq!(clock.instant() - start, Duration::ZERO);
    }
}

#[tokio::test]
async fn a_player_gets_neither_a_name_nor_a_version() {
    let more = format!("range: bytes=1-\r\nif-range: {}\r\n", version());
    for more in ["", &more] {
        let answer = send(request("GET", TALK, "original", more)).await;
        assert_eq!((answer.status, &*answer.body), (200, "data"));
        for name in ["content-disposition", "etag", "cache-control"] {
            assert_eq!(answer.header(name), None, "{name}");
        }
    }
}
