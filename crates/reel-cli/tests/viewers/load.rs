use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    time::Duration,
};

use bytes::Bytes;
use reel_cli::{Load, LoadError, Stall, StatusError, WatchError, load, summary};
use reel_types::{
    SessionId, Timestamp, VideoId,
    api::{PlaybackReport, PlayerEvent, VideoInfo, VideoList},
};

use crate::site::{
    Fault, Faults, LENGTH, Request, SEGMENT, SEGMENTS, Site, VIDEO, assert_close, files, folder,
};

const OLDER: VideoId = VideoId::from_bytes([8; 16]);
const PERIOD: Duration = Duration::from_secs(10);

/// The videos of `files` in a library where two have the same title.
fn library() -> BTreeMap<String, Bytes> {
    let video = |id, title: &str| VideoInfo {
        id,
        title: title.into(),
        media_type: "video/mp4".into(),
        size: 1,
        created_at: Timestamp::from_millis(0),
    };
    let videos = vec![
        video(VideoId::from_bytes([9; 16]), "another"),
        video(VIDEO, "talk"),
        video(OLDER, "talk"),
    ];
    let list = serde_json::to_vec(&VideoList { videos }).unwrap();
    let mut files = files(Some(SEGMENT));
    files.insert("/v1/videos".into(), list.into());
    // Not empty, so that the answer can be cut off.
    files.insert(format!("{}/events", folder()), "taken".into());
    files
}

async fn start(
    name: &str,
    viewers: u32,
    faults: Faults,
) -> (Result<Load, LoadError>, Vec<Request>) {
    let (env, site) = Site::start(library(), faults);
    let gateways = "http://a:1,http://b:1".parse().unwrap();
    let viewers = NonZeroU32::new(viewers).unwrap();
    let loading = load(env.clone(), gateways, name, viewers);
    let result = env.timeout(LENGTH * 10, loading).await.unwrap();
    (result, site.requests())
}

fn is_report(request: &&Request) -> bool {
    request.path.ends_with("/events")
}

fn events(report: &Request) -> Vec<PlayerEvent> {
    let report: PlaybackReport = serde_json::from_slice(&report.body).unwrap();
    report.events
}

fn plays<'a>(reports: impl Iterator<Item = &'a Request>) -> Vec<u32> {
    let events = reports.flat_map(events);
    let plays = events.filter_map(|event| match event {
        PlayerEvent::Play { segment } => Some(segment),
        PlayerEvent::Stall { .. } | PlayerEvent::Seek { .. } => None,
    });
    plays.collect()
}

#[tokio::test(start_paused = true)]
async fn each_viewer_reports_every_segment_once() {
    let (load, requests) = start("talk", 3, |_, _, _| None).await;
    let load = load.unwrap();
    assert_eq!(load.video.id, VIDEO);
    assert_eq!(load.viewers.len(), 3);
    for viewer in &load.viewers {
        assert_eq!(viewer.plays, SEGMENTS);
        assert_eq!(viewer.stalls, []);
        assert!(viewer.problem.is_none() && viewer.unreported.is_none());
    }
    let expected = "3 viewers of talk\nsegments played: 30\nstalls: 0\n\
                    longest wait for a segment: 0 ms\n\
                    files served: node 1: 30, node 2: 24, node 3: 18\n";
    assert_eq!(summary(&load), expected);

    let mut watching = requests
        .iter()
        .filter(|request| request.path != "/v1/videos");
    assert!(watching.all(|request| request.session.is_some()));
    let sessions = requests
        .iter()
        .filter_map(|request| request.session.as_ref());
    let sessions: BTreeSet<_> = sessions.collect();
    assert_eq!(sessions.len(), 3);
    let mut starts = Vec::new();
    for session in sessions {
        assert!(session.parse::<SessionId>().is_ok(), "{session}");
        let of_viewer = || {
            let requests = requests.iter();
            requests.filter(|request| request.session.as_ref() == Some(session))
        };
        let first = of_viewer().next().unwrap();
        starts.push((first.at, &*first.host));
        let all: Vec<_> = (0..SEGMENTS as u32).collect();
        assert_eq!(plays(of_viewer().filter(is_report)), all);
        for (number, report) in (1..).zip(of_viewer().filter(is_report)) {
            assert_close(report.at, first.at + PERIOD * number);
        }
    }
    starts.sort();
    for ((at, host), (expected, gateway)) in starts.into_iter().zip([(0, "a"), (5, "b"), (10, "a")])
    {
        assert_close(at, Duration::from_secs(expected) / 3);
        assert_eq!(host, gateway);
    }
}

/// The video stands still from 24 to 32 seconds, in front of the fifth segment.
#[tokio::test(start_paused = true)]
async fn a_segment_that_has_not_arrived_is_not_played() {
    let silent: Faults = |_, path, at| {
        (path.contains("720p") && (10..30).contains(&at.as_secs())).then_some(Fault::Silent)
    };
    let (load, requests) = start("talk", 1, silent).await;
    let load = load.unwrap();
    let [Stall { at, lasted }] = load.viewers[0].stalls[..] else {
        panic!("{:?}", load.viewers);
    };
    assert_eq!(at, Duration::from_secs(24));
    assert_close(lasted, Duration::from_secs(8));
    assert_close(load.viewers[0].longest_wait, Duration::from_secs(20));
    let text = summary(&load);
    assert!(text.contains("stalls: 1, the longest 8.0 s\n"), "{text}");
    assert!(text.contains("wait for a segment: 20.0 s\n"), "{text}");

    let reports: Vec<_> = requests.iter().filter(is_report).collect();
    let during = |report: &&&Request| report.at < Duration::from_secs(31);
    let told = reports
        .iter()
        .filter(during)
        .flat_map(|report| events(report));
    let expected = [0, 1, 2, 3].map(|segment| PlayerEvent::Play { segment });
    assert_eq!(told.collect::<Vec<_>>(), expected);
    let stalls = reports.iter().flat_map(|report| events(report));
    let stalls = stalls.filter_map(|event| match event {
        PlayerEvent::Stall { segment, millis } => Some((segment, millis)),
        PlayerEvent::Play { .. } | PlayerEvent::Seek { .. } => None,
    });
    let [(3, millis)] = stalls.collect::<Vec<_>>()[..] else {
        panic!("{:?}", load.viewers);
    };
    assert_close(Duration::from_millis(millis.into()), lasted);
    let all: Vec<_> = (0..SEGMENTS as u32).collect();
    assert_eq!(plays(reports.into_iter()), all);
}

#[tokio::test(start_paused = true)]
async fn a_lost_report_is_never_repeated() {
    let lost: [Faults; 4] = [
        |host, path, _| (host == "a" && path.ends_with("/events")).then_some(Fault::Unreachable),
        |host, path, _| (host == "a" && path.ends_with("/events")).then_some(Fault::Refused(503)),
        |host, path, _| (host == "a" && path.ends_with("/events")).then_some(Fault::Silent),
        |host, path, _| (host == "a" && path.ends_with("/events")).then_some(Fault::Cut),
    ];
    for faults in lost {
        let (load, requests) = start("talk", 1, faults).await;
        let load = load.unwrap();
        assert_eq!(load.viewers[0].plays, SEGMENTS);
        assert_eq!(load.viewers[0].stalls, []);
        let unreported = load.viewers[0].unreported.as_ref().unwrap();
        assert_eq!(unreported.plays, 2);
        assert!(matches!(unreported.problem, StatusError::Failed(_)));
        let text = summary(&load);
        assert!(text.contains("may not be counted: 2 ("), "{text}");

        let reports = || requests.iter().filter(is_report);
        let all: Vec<_> = (0..SEGMENTS as u32).collect();
        assert_eq!(plays(reports()), all);
        let hosts: BTreeSet<_> = reports().skip(1).map(|report| &*report.host).collect();
        assert_eq!(hosts, BTreeSet::from(["b"]));
    }
}

#[tokio::test(start_paused = true)]
async fn a_viewer_that_gives_up_tells_what_it_has_seen() {
    let broken: Faults =
        |_, path, at| (path.contains("/hls/") && at.as_secs() >= 10).then_some(Fault::Refused(500));
    let (load, requests) = start("talk", 1, broken).await;
    let load = load.unwrap();
    assert!(matches!(
        load.gave_up().next(),
        Some(WatchError::Stopped(_))
    ));
    let seen: Vec<_> = (0..load.viewers[0].plays as u32).collect();
    assert!((2..SEGMENTS).contains(&seen.len()), "{seen:?}");
    assert_eq!(plays(requests.iter().filter(is_report)), seen);
    let text = summary(&load);
    let reason = "viewers that gave up: 1 (the video stopped, because the server no longer sends \
                  it: the server answered 500";
    assert!(text.contains(reason), "{text}");
}

#[tokio::test(start_paused = true)]
async fn a_video_is_found_by_its_id_or_its_title() {
    let first_is_lost: Faults =
        |host, path, _| (host == "a" && path == "/v1/videos").then_some(Fault::Unreachable);
    let (load, _) = start(&VIDEO.to_string(), 1, first_is_lost).await;
    assert_eq!(load.unwrap().video.id, VIDEO);

    let (load, requests) = start("nothing", 1, |_, _, _| None).await;
    assert!(matches!(load, Err(LoadError::NoSuchVideo(name)) if name == "nothing"));
    assert_eq!(requests.len(), 1);

    let refused: Faults = |_, _, _| Some(Fault::Refused(503));
    let (load, requests) = start("talk", 1, refused).await;
    assert!(matches!(load, Err(LoadError::NoList(_))));
    assert_eq!(requests.len(), 2);
}
