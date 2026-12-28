use std::time::Duration;

use video_env::Env;
use video_types::{PlaybackEvent, VideoId};

use crate::library::{
    Answer, NEW, SEGMENTS, SESSION, TALK, UNKNOWN, new_log, send, send_with, stored,
};

const MOST_BYTES: usize = 16 * 1024;

fn head(video: VideoId, session: Option<&str>, length: usize) -> String {
    let session = session.map(|session| format!("Video-Session: {session}\r\n"));
    format!(
        "POST /v1/videos/{video}/events HTTP/1.1\r\nhost: gateway\r\nconnection: close\r\n\
         content-type: application/json\r\ncontent-length: {length}\r\n{}\r\n",
        session.unwrap_or_default()
    )
}

async fn report(video: VideoId, session: Option<&str>, body: &str) -> Answer {
    send(head(video, session, body.len()) + body).await
}

fn events(events: &[&str]) -> String {
    format!(r#"{{"events":[{}]}}"#, events.join(","))
}

const START: &str = r#"{"kind":"start"}"#;

fn play(segment: u32) -> String {
    events(&[&format!(r#"{{"kind":"play","segment":{segment}}}"#)])
}

#[tokio::test]
async fn what_a_player_says_is_accepted() {
    let all = events(&[
        r#"{"kind":"play","segment":0}"#,
        r#"{"kind":"stall","segment":1,"millis":1200}"#,
        r#"{"kind":"seek","from":2,"to":0}"#,
    ]);
    for body in [all, events(&[]), play(SEGMENTS - 1)] {
        assert_eq!(
            report(TALK, Some(SESSION), &body).await.status,
            202,
            "{body}"
        );
    }
}

#[tokio::test]
async fn the_event_log_gets_all_that_a_player_says() {
    let log = new_log();
    let body = events(&[
        START,
        r#"{"kind":"play","segment":0}"#,
        r#"{"kind":"stall","segment":1,"millis":1200}"#,
        r#"{"kind":"seek","from":2,"to":0}"#,
    ]);
    let request = head(TALK, Some(SESSION), body.len()) + &body;
    assert_eq!(send_with(&log, request).await.status, 202);
    let (video, session) = (TALK, SESSION.parse().unwrap());
    let expected = [
        PlaybackEvent::Started { video, session },
        PlaybackEvent::SegmentPlayed {
            video,
            session,
            segment: 0,
        },
        PlaybackEvent::Stall {
            video,
            session,
            segment: 1,
            millis: 1200,
        },
        PlaybackEvent::Seek {
            video,
            session,
            from: 2,
            to: 0,
        },
    ];
    assert_eq!(stored(&log).await, expected);
}

#[tokio::test]
async fn the_event_log_gets_nothing_of_a_refused_report() {
    let log = new_log();
    let body = events(&[
        r#"{"kind":"play","segment":0}"#,
        r#"{"kind":"play","segment":3}"#,
    ]);
    let request = head(TALK, Some(SESSION), body.len()) + &body;
    send_with(&log, request).await.assert_refused(422, "");
    assert_eq!(stored(&log).await, []);
}

#[tokio::test(start_paused = true)]
async fn a_report_does_not_wait_for_an_event_log_that_has_stopped() {
    let log = new_log();
    log.stop();
    let body = play(0);
    let request = head(TALK, Some(SESSION), body.len()) + &body;
    let clock = Env::real().clock;
    let start = clock.instant();
    assert_eq!(send_with(&log, request).await.status, 202);
    assert_eq!(clock.instant() - start, Duration::ZERO);
}

#[tokio::test]
async fn a_report_needs_the_session_of_its_viewer() {
    for session in [None, Some(""), Some("7"), Some(&*SESSION.to_uppercase())] {
        let refused = report(TALK, session, &play(0)).await;
        refused.assert_refused(400, "Video-Session");
    }
}

#[tokio::test]
async fn only_what_can_be_streamed_can_be_played() {
    let refused = report(UNKNOWN, Some(SESSION), &play(0)).await;
    refused.assert_refused(404, "no such video");
    let refused = report(NEW, Some(SESSION), &play(0)).await;
    refused.assert_refused(404, "ready to stream");
}

#[tokio::test]
async fn any_video_that_exists_can_be_started() {
    for (video, log) in [(TALK, new_log()), (NEW, new_log())] {
        let body = events(&[START]);
        let request = head(video, Some(SESSION), body.len()) + &body;
        assert_eq!(send_with(&log, request).await.status, 202);
        let session = SESSION.parse().unwrap();
        let expected = [PlaybackEvent::Started { video, session }];
        assert_eq!(stored(&log).await, expected);
    }
    let refused = report(UNKNOWN, Some(SESSION), &events(&[START])).await;
    refused.assert_refused(404, "no such video");

    let log = new_log();
    let body = events(&[START, r#"{"kind":"play","segment":0}"#]);
    let request = head(NEW, Some(SESSION), body.len()) + &body;
    send_with(&log, request)
        .await
        .assert_refused(404, "ready to stream");
    assert_eq!(stored(&log).await, []);
}

#[tokio::test]
async fn one_unknown_segment_spoils_a_report() {
    for unknown in [
        r#"{"kind":"play","segment":3}"#,
        r#"{"kind":"stall","segment":3,"millis":1}"#,
        r#"{"kind":"seek","from":3,"to":0}"#,
        r#"{"kind":"seek","from":0,"to":3}"#,
    ] {
        let body = events(&[r#"{"kind":"play","segment":0}"#, unknown]);
        let refused = report(TALK, Some(SESSION), &body).await;
        refused.assert_refused(422, "no segment 3");
    }
}

#[tokio::test]
async fn a_report_has_a_limited_size() {
    let play_of_the_first = r#"{"kind":"play","segment":0}"#;
    let body = events(&[play_of_the_first; 100]);
    assert_eq!(report(TALK, Some(SESSION), &body).await.status, 202);
    let body = events(&[play_of_the_first; 101]);
    let refused = report(TALK, Some(SESSION), &body).await;
    refused.assert_refused(413, "at most 100 events");

    let body = format!("{:MOST_BYTES$}", play(0));
    assert_eq!(report(TALK, Some(SESSION), &body).await.status, 202);
    let refused = report(TALK, Some(SESSION), &(body + " ")).await;
    refused.assert_refused(413, "");
}

#[tokio::test]
async fn anything_else_is_refused() {
    for (body, status) in [
        ("", 400),
        (r#"{"events":["#, 400),
        ("{}", 422),
        (r#"{"events":[{"kind":"pause","segment":0}]}"#, 422),
        (r#"{"events":[{"kind":"play","segment":-1}]}"#, 422),
        (r#"{"events":[{"kind":"play","segment":4294967296}]}"#, 422),
        (r#"{"events":[{"kind":"seek","from":0}]}"#, 422),
    ] {
        let refused = report(TALK, Some(SESSION), body).await;
        refused.assert_refused(status, "");
    }
    let get = head(TALK, Some(SESSION), 0).replacen("POST", "GET", 1);
    send(get).await.assert_refused(405, "");
}

#[tokio::test(start_paused = true)]
async fn a_report_that_never_arrives_is_given_up() {
    let half = head(TALK, Some(SESSION), 100) + r#"{"events":"#;
    send(half).await.assert_refused(408, "in time");
}
