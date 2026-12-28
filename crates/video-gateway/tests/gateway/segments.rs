use std::time::Duration;

use video_env::Env;
use video_types::{PlaybackEvent, Quality};

use crate::library::{Answer, NODE, SESSION, TALK, new_log, send, send_with, stored};

fn request(path: &str, session: Option<&str>) -> String {
    let session = session.map(|session| format!("Video-Session: {session}\r\n"));
    format!(
        "GET /v1/videos/{TALK}/{path} HTTP/1.1\r\nhost: gateway\r\nconnection: close\r\n{}\r\n",
        session.unwrap_or_default()
    )
}

async fn get(path: &str) -> Answer {
    send(request(path, None)).await
}

fn sent(segment: u32) -> PlaybackEvent {
    PlaybackEvent::SegmentSent {
        video: TALK,
        session: SESSION.parse().unwrap(),
        segment,
        quality: Quality::new(360),
        node: NODE,
    }
}

#[tokio::test]
async fn a_segment_names_the_node_that_had_it() {
    let node = NODE.to_string();
    for (path, media_type) in [
        ("hls/1/360p/0.m4s", "video/mp4"),
        ("hls/1/360p/init-0.mp4", "video/mp4"),
        ("hls/1/sound/0.m4s", "audio/mp4"),
    ] {
        let answer = get(path).await;
        assert_eq!((answer.status, &*answer.body), (200, "data"), "{path}");
        assert_eq!(answer.header("video-node"), Some(&*node), "{path}");
        assert_eq!(answer.header("content-type"), Some(media_type), "{path}");
    }
    for path in ["master.m3u8", "hls/1/360p.m3u8", "hls/1/360p/9.m4s"] {
        assert_eq!(get(path).await.header("video-node"), None, "{path}");
    }
}

#[tokio::test]
async fn the_event_log_gets_every_segment_of_the_picture() {
    let log = new_log();
    for path in ["hls/1/360p/1.m4s", "hls/1/360p/0.m4s", "hls/1/360p/0.m4s"] {
        let answer = send_with(&log, request(path, Some(SESSION))).await;
        assert_eq!(answer.status, 200, "{path}");
    }
    assert_eq!(stored(&log).await, [sent(1), sent(0), sent(0)]);
}

#[tokio::test]
async fn the_event_log_gets_nothing_else() {
    let log = new_log();
    for (path, status) in [
        ("master.m3u8", 200),
        ("hls/1/360p.m3u8", 200),
        ("hls/1/360p/init-0.mp4", 200),
        ("hls/1/sound/0.m4s", 200),
        ("hls/1/360p/2.m4s", 500),
        ("hls/1/360p/9.m4s", 404),
    ] {
        let answer = send_with(&log, request(path, Some(SESSION))).await;
        assert_eq!(answer.status, status, "{path}");
    }
    assert_eq!(stored(&log).await, []);
}

#[tokio::test]
async fn a_segment_is_sent_without_a_session_but_not_counted() {
    let log = new_log();
    for session in [None, Some(""), Some("7")] {
        let answer = send_with(&log, request("hls/1/360p/0.m4s", session)).await;
        assert_eq!((answer.status, &*answer.body), (200, "data"), "{session:?}");
    }
    assert_eq!(stored(&log).await, []);
}

#[tokio::test(start_paused = true)]
async fn a_segment_does_not_wait_for_an_event_log_that_has_stopped() {
    let log = new_log();
    log.stop();
    let clock = Env::real().clock;
    let start = clock.instant();
    let answer = send_with(&log, request("hls/1/360p/0.m4s", Some(SESSION))).await;
    assert_eq!((answer.status, &*answer.body), (200, "data"));
    assert_eq!(clock.instant() - start, Duration::ZERO);
    log.start();
    assert_eq!(stored(&log).await, [sent(0)]);
}
