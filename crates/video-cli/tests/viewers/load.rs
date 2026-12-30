use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    time::Duration,
};

use bytes::Bytes;
use video_cli::{Crowd, Load, LoadError, Stall, StatusError, WatchError, load, summary};
use video_types::{
    FileKind, SessionId, Timestamp, VideoFormat, VideoId,
    api::{PlaybackReport, PlayerEvent, VideoDetails, VideoInfo},
};

use crate::site::{
    Fault, Faults, LENGTH, Request, SEGMENT, SEGMENTS, Site, VIDEO, assert_close, files, folder,
};

const UNKNOWN: VideoId = VideoId::from_bytes([8; 16]);
const PERIOD: Duration = Duration::from_secs(10);

/// The files of the video, and what the page of it asks for.
fn talk() -> BTreeMap<String, Bytes> {
    let details = VideoDetails {
        video: VideoInfo {
            id: VIDEO,
            title: "talk".into(),
            name: "talk.mp4".into(),
            media_type: "video/mp4".into(),
            kind: FileKind::Video(VideoFormat::Mp4),
            size: 1,
            created_at: Timestamp::from_millis(0),
        },
        processing: None,
        yours: None,
    };
    let details = serde_json::to_vec(&details).unwrap();
    let mut files = files(Some(SEGMENT));
    files.insert(folder(), details.into());
    // Not empty, so that the answer can be cut off.
    files.insert(format!("{}/events", folder()), "taken".into());
    files
}

/// All start within five seconds, and each plays the video once.
async fn start(
    video: VideoId,
    viewers: u32,
    faults: Faults,
) -> (Result<Load, LoadError>, Vec<Request>) {
    start_crowd(video, crowd(viewers, 5, None), faults).await
}

fn crowd(viewers: u32, over: u64, length: Option<Duration>) -> Crowd {
    Crowd {
        viewers: NonZeroU32::new(viewers).unwrap(),
        over: Duration::from_secs(over),
        length,
    }
}

async fn start_crowd(
    video: VideoId,
    crowd: Crowd,
    faults: Faults,
) -> (Result<Load, LoadError>, Vec<Request>) {
    let (env, site) = Site::start(talk(), faults);
    let gateways = "http://a:1,http://b:1".parse().unwrap();
    let loading = load(env.clone(), gateways, video, crowd);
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
        PlayerEvent::Start | PlayerEvent::Stall { .. } | PlayerEvent::Seek { .. } => None,
    });
    plays.collect()
}

/// Whether the reports of one viewer begin with its only start.
fn has_one_start<'a>(reports: impl Iterator<Item = &'a Request>) -> bool {
    let events: Vec<_> = reports.flat_map(events).collect();
    let is_start = |event: &&PlayerEvent| matches!(event, PlayerEvent::Start);
    events.first() == Some(&PlayerEvent::Start) && events.iter().filter(is_start).count() == 1
}

#[tokio::test(start_paused = true)]
async fn each_viewer_reports_every_segment_once() {
    let (load, requests) = start(VIDEO, 3, |_, _, _| None).await;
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

    let mut watching = requests.iter().filter(|request| request.path != folder());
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
        assert!(has_one_start(of_viewer().filter(is_report)));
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
    let (load, requests) = start(VIDEO, 1, silent).await;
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
    assert_eq!(told.skip(1).collect::<Vec<_>>(), expected);
    let stalls = reports.iter().flat_map(|report| events(report));
    let stalls = stalls.filter_map(|event| match event {
        PlayerEvent::Stall { segment, millis } => Some((segment, millis)),
        PlayerEvent::Start | PlayerEvent::Play { .. } | PlayerEvent::Seek { .. } => None,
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
        let (load, requests) = start(VIDEO, 1, faults).await;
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
    let (load, requests) = start(VIDEO, 1, broken).await;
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

/// The video takes a minute. The first viewer starts at once and the second after five seconds.
#[tokio::test(start_paused = true)]
async fn a_new_viewer_takes_the_place_of_each_one_that_reaches_the_end() {
    let length = Duration::from_secs(150);
    let (load, requests) = start_crowd(VIDEO, crowd(2, 10, Some(length)), |_, _, _| None).await;
    let load = load.unwrap();
    for viewer in &load.viewers {
        assert_eq!(viewer.stalls, []);
        assert!(viewer.problem.is_none() && viewer.unreported.is_none());
    }
    let mut counts: Vec<_> = load.viewers.iter().map(|viewer| viewer.plays).collect();
    counts.sort();
    assert_eq!(counts, [5, 5, 10, 10, 10, 10]);
    let text = summary(&load);
    let expected = "6 viewers of talk, 2 at a time\nsegments played: 50\nstalls: 0\n";
    assert!(text.starts_with(expected), "{text}");
    assert_eq!(plays(requests.iter().filter(is_report)).len(), 50);

    let mut sessions = BTreeMap::new();
    for request in &requests {
        if let Some(session) = &request.session {
            let of_session = sessions.entry(session).or_insert_with(Vec::new);
            of_session.push(request);
        }
    }
    let mut viewers: Vec<_> = sessions.into_values().collect();
    viewers.sort_by_key(|requests| requests[0].at);
    let expected = [(0, 10), (5, 10), (60, 10), (65, 10), (120, 5), (125, 5)];
    assert_eq!(viewers.len(), expected.len());
    for (requests, (start, played)) in viewers.into_iter().zip(expected) {
        assert_close(requests[0].at, Duration::from_secs(start));
        let reports = || requests.iter().copied().filter(is_report);
        assert_eq!(plays(reports()), (0..played).collect::<Vec<_>>());
        assert!(has_one_start(reports()));
        let last = requests.last().unwrap();
        assert!(is_report(last));
        let left = Duration::from_secs(start) + LENGTH;
        assert_close(last.at, left.min(length));
    }
}

/// Its second report is on the way from 23 to 26 seconds, and the fifth segment starts at 24.
#[tokio::test(start_paused = true)]
async fn nothing_plays_on_once_a_viewer_has_left() {
    let silent: Faults = |_, path, _| path.ends_with("/events").then_some(Fault::Silent);
    let length = Duration::from_millis(23_500);
    let (load, requests) = start_crowd(VIDEO, crowd(1, 5, Some(length)), silent).await;
    let load = load.unwrap();
    let [viewer] = &load.viewers[..] else {
        panic!("{:?}", load.viewers);
    };
    assert_eq!((viewer.plays, &*viewer.stalls), (4, &[][..]));
    assert!(viewer.problem.is_none());
    assert_eq!(viewer.unreported.as_ref().unwrap().plays, 4);
    let reports = || requests.iter().filter(is_report);
    assert_eq!(plays(reports()), [0, 1, 2, 3]);
    let times: Vec<_> = reports().map(|report| report.at).collect();
    assert_eq!(times.len(), 2, "{times:?}");
}

/// The video stands still from 24 seconds on.
#[tokio::test(start_paused = true)]
async fn a_viewer_that_leaves_during_a_stall_has_not_given_up() {
    let silent: Faults =
        |_, path, at| (path.contains("720p") && at.as_secs() >= 10).then_some(Fault::Silent);
    let length = Duration::from_secs(27);
    let (load, requests) = start_crowd(VIDEO, crowd(1, 5, Some(length)), silent).await;
    let load = load.unwrap();
    assert_eq!((load.viewers.len(), load.gave_up().count()), (1, 0));
    let [Stall { at, lasted }] = load.viewers[0].stalls[..] else {
        panic!("{:?}", load.viewers);
    };
    assert_eq!(at, Duration::from_secs(24));
    assert_close(lasted, Duration::from_secs(3));
    let reports = requests.iter().filter(is_report);
    let stalls = reports.flat_map(events).filter_map(|event| match event {
        PlayerEvent::Stall { segment, .. } => Some(segment),
        PlayerEvent::Start | PlayerEvent::Play { .. } | PlayerEvent::Seek { .. } => None,
    });
    assert_eq!(stalls.collect::<Vec<_>>(), [3]);
}

#[tokio::test(start_paused = true)]
async fn nobody_takes_the_place_of_a_viewer_that_gives_up() {
    let broken: Faults = |_, path, _| path.contains("/hls/").then_some(Fault::Refused(500));
    let (load, requests) = start_crowd(VIDEO, crowd(2, 5, Some(LENGTH * 5)), broken).await;
    let load = load.unwrap();
    assert_eq!((load.viewers.len(), load.gave_up().count()), (2, 2));
    // A video that never began to play has no view.
    let told: Vec<_> = requests.iter().filter(is_report).flat_map(events).collect();
    assert_eq!(told, []);
}

#[tokio::test(start_paused = true)]
async fn nobody_leaves_before_all_have_started() {
    let length = Some(Duration::from_secs(4));
    let (load, requests) = start_crowd(VIDEO, crowd(2, 5, length), |_, _, _| None).await;
    assert!(matches!(load, Err(LoadError::TooShort)));
    assert!(requests.is_empty());
}

#[tokio::test(start_paused = true)]
async fn any_gateway_can_say_which_video_it_is() {
    let first_is_lost: Faults =
        |host, path, _| (host == "a" && path == folder()).then_some(Fault::Unreachable);
    let (load, _) = start(VIDEO, 1, first_is_lost).await;
    assert_eq!(load.unwrap().video.id, VIDEO);

    let refused: Faults = |_, _, _| Some(Fault::Refused(503));
    for (video, faults) in [(UNKNOWN, (|_, _, _| None) as Faults), (VIDEO, refused)] {
        let (load, requests) = start(video, 1, faults).await;
        assert!(matches!(load, Err(LoadError::NoVideo(_))));
        assert_eq!(requests.len(), 2);
    }
}
