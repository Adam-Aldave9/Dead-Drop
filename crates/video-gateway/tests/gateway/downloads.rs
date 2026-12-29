//! What a browser gets when it saves the file of a video.

use video_types::{OwnerKey, VideoId};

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
async fn a_download_is_no_view() {
    let log = new_log();
    let session = format!("video-session: {SESSION}\r\n");
    for more in [session.clone(), format!("{session}range: bytes=1-\r\n")] {
        let answer = send_with(&log, request("GET", TALK, "download", &more)).await;
        assert!([200, 206].contains(&answer.status), "{}", answer.body);
    }
    assert_eq!(stored(&log).await, []);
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
