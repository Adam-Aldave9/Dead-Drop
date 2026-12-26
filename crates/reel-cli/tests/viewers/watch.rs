use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
    time::Duration,
};

use bytes::Bytes;
use reel_cli::{RequestError, Stall, WatchError, Watched, watch};
use reel_types::Quality;

use crate::site::{
    BUFFER, Fault, Faults, LARGE, LENGTH, Request, SEGMENT, SEGMENTS, SMALL, Site, VIDEO,
    assert_close, files, folder,
};

struct Played {
    result: Result<Watched, WatchError>,
    took: Duration,
    received: Vec<(String, Bytes)>,
    requests: Vec<Request>,
}

async fn play(files: BTreeMap<String, Bytes>, quality: Option<Quality>, faults: Faults) -> Played {
    let (env, site) = Site::start(files, faults);
    let received = Mutex::new(Vec::new());
    let note = |path: &str, data: &Bytes| {
        let mut received = received.lock().unwrap();
        received.push((path.to_owned(), data.clone()));
    };
    let gateways = "http://a:1,http://b:1".parse().unwrap();
    let watching = watch(env.clone(), gateways, VIDEO, quality, note);
    let result = env.timeout(LENGTH * 10, watching).await.unwrap();
    Played {
        result,
        took: site.start.elapsed(),
        received: received.into_inner().unwrap(),
        requests: site.requests(),
    }
}

#[tokio::test(start_paused = true)]
async fn a_video_plays_at_its_own_speed_with_a_short_buffer() {
    let files = files(Some(SEGMENT));
    let played = play(files.clone(), None, |_, _, _| None).await;
    let watched = played.result.unwrap();
    let expected = Watched {
        qualities: BTreeSet::from([SMALL, LARGE]),
        has_sound: true,
        length: LENGTH,
        stalls: Vec::new(),
    };
    assert_eq!(watched, expected);
    assert_close(played.took, LENGTH);

    for track in ["720p", "sound"] {
        let folder = format!("{}/hls/1/{track}/", folder());
        for number in 0..SEGMENTS {
            let path = format!("{folder}{number}.m4s");
            let asked = played.requests.iter().find(|request| request.path == path);
            let earliest = (SEGMENT * number as u32).saturating_sub(BUFFER);
            assert_close(asked.unwrap().at, earliest);
        }
        let received = played.received.iter();
        let received = received.filter(|(path, _)| path.starts_with(&folder));
        let names: Vec<_> = received.map(|(path, _)| &path[folder.len()..]).collect();
        let expected = [
            "init-0.mp4",
            "0.m4s",
            "1.m4s",
            "2.m4s",
            "3.m4s",
            "4.m4s",
            "init-1.mp4",
            "5.m4s",
            "6.m4s",
            "7.m4s",
            "8.m4s",
            "9.m4s",
        ];
        assert_eq!(names, expected);
    }
    assert_eq!(played.received.len(), 24);
    assert!(
        played
            .received
            .iter()
            .all(|(path, data)| files[path] == data)
    );
}

#[tokio::test(start_paused = true)]
async fn any_size_can_be_chosen() {
    let played = play(files(None), Some(SMALL), |_, _, _| None).await;
    assert!(!played.result.unwrap().has_sound);
    assert!(
        played
            .received
            .iter()
            .all(|(path, _)| path.contains("/360p/"))
    );

    let played = play(files(None), Some(Quality::new(480)), |_, _, _| None).await;
    assert!(matches!(played.result, Err(WatchError::NoSuchQuality)));
}

#[tokio::test(start_paused = true)]
async fn a_lost_gateway_does_not_stop_the_video() {
    let lost: [Faults; 5] = [
        |host, _, at| (host == "a" && at.as_secs() >= 10).then_some(Fault::Unreachable),
        |host, _, at| (host == "a" && at.as_secs() >= 10).then_some(Fault::Refused(503)),
        |host, _, at| (host == "a" && at.as_secs() >= 10).then_some(Fault::Silent),
        |host, _, at| (host == "a" && at.as_secs() >= 10).then_some(Fault::Cut),
        |host, _, at| (host == "a" && at.as_secs() >= 10).then_some(Fault::HalfSilent),
    ];
    let files = files(Some(SEGMENT));
    for faults in lost {
        let played = play(files.clone(), None, faults).await;
        assert_eq!(played.result.unwrap().stalls, []);
        assert_close(played.took, LENGTH);
        assert_eq!(played.received.len(), 24);
        assert!(
            played
                .received
                .iter()
                .all(|(path, data)| files[path] == data)
        );
    }
}

/// The third segment ends at 18 seconds, and the fourth comes at 6. The next is due at 12.
/// Every try costs 3 seconds and a pause of one, so the first to succeed is the one at 32.
#[tokio::test(start_paused = true)]
async fn a_video_that_runs_dry_stands_still_until_the_next_segment() {
    let silent: [Faults; 3] = [
        |_, _, at| (10..30).contains(&at.as_secs()).then_some(Fault::Silent),
        |_, path, at| {
            (path.contains("sound") && (10..30).contains(&at.as_secs())).then_some(Fault::Silent)
        },
        |_, path, at| {
            (path.contains("720p") && (10..30).contains(&at.as_secs())).then_some(Fault::Silent)
        },
    ];
    for faults in silent {
        let played = play(files(Some(SEGMENT)), None, faults).await;
        let stalls = played.result.unwrap().stalls;
        let [Stall { at, lasted }] = stalls[..] else {
            panic!("{stalls:?}");
        };
        assert_eq!(at, Duration::from_secs(24));
        assert_close(lasted, Duration::from_secs(8));
        assert_close(played.took, LENGTH + lasted);
    }
}

#[tokio::test(start_paused = true)]
async fn waiting_for_the_first_segment_is_not_a_stall() {
    let slow: [Faults; 2] = [
        |_, _, at| (at.as_secs() < 5).then_some(Fault::Silent),
        |_, path, at| (path.contains("sound") && at.as_secs() < 5).then_some(Fault::Silent),
    ];
    for faults in slow {
        let played = play(files(Some(SEGMENT)), None, faults).await;
        assert_eq!(played.result.unwrap().stalls, []);
        assert_close(played.took, LENGTH + Duration::from_secs(8));
    }
}

#[tokio::test(start_paused = true)]
async fn a_gateway_may_hear_of_a_new_version_late() {
    let faults: Faults =
        |_, path, at| (path.contains("/hls/") && at.as_secs() < 2).then_some(Fault::Refused(404));
    let played = play(files(Some(SEGMENT)), None, faults).await;
    assert_eq!(played.result.unwrap().stalls, []);
    assert_close(played.took, LENGTH + Duration::from_secs(2));
}

#[tokio::test(start_paused = true)]
async fn a_sound_that_ends_early_holds_up_nothing() {
    let played = play(files(Some(SEGMENT / 2)), None, |_, _, _| None).await;
    let watched = played.result.unwrap();
    assert_eq!((watched.length, watched.stalls), (LENGTH, Vec::new()));
}

#[tokio::test(start_paused = true)]
async fn a_viewer_asks_only_so_often() {
    let faults: Faults = |_, _, at| (at.as_secs() >= 10).then_some(Fault::Refused(503));
    let played = play(files(None), None, faults).await;
    let Err(WatchError::Stopped(RequestError::Refused(refusal))) = played.result else {
        panic!("{:?}", played.result);
    };
    assert_eq!(refusal.status, 503);
    let refused = played
        .requests
        .iter()
        .filter(|request| request.at.as_secs() >= 10);
    assert_eq!(refused.count(), 11);
    assert_close(played.took, Duration::from_secs(22));
}
