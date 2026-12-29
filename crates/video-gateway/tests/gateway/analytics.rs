use std::{collections::BTreeMap, future::pending, sync::Arc, time::Duration};

use video_env::Env;
use video_types::{
    Analytics, ClusterEvent, ClusterId, EventNumber, HotList, LogPosition, Logged, News, NodeId,
    Reply, StoreError, Timestamp, Totals, VideoId, VideoStats,
};

use crate::library::{Answer, NEW, TALK, UNKNOWN, send_to_admin};

const VIEWERS: &str = "/v1/cluster/viewers";
const TIMELINE: &str = "/v1/cluster/events";

/// Nobody has played the second segment. The video never had a tenth.
#[derive(Clone, Copy)]
enum Counted {
    Everything,
    TooLittle,
    Unreachable,
    Silent,
}

impl Counted {
    fn answer<T: Send + 'static>(self, counts: T) -> Reply<'static, Option<T>> {
        Box::pin(async move {
            match self {
                Self::Everything => Ok(Some(counts)),
                Self::TooLittle => Ok(None),
                Self::Unreachable => Err(StoreError::Unavailable("it is gone".into())),
                Self::Silent => pending().await,
            }
        })
    }
}

impl Analytics for Counted {
    /// Each video has as many viewers as its ID says.
    fn viewers(&self, videos: Vec<VideoId>) -> Reply<'_, Option<Vec<u64>>> {
        let viewers = videos.iter().map(|video| video.as_bytes()[0].into());
        self.answer(viewers.collect())
    }

    fn stats(&self, video: VideoId) -> Reply<'_, Option<VideoStats>> {
        assert_ne!(video, UNKNOWN);
        self.answer(VideoStats {
            viewers: (video == TALK).then_some(4),
            totals: Totals {
                views: 6,
                stalls: 2,
                stalled_millis: 900,
                downloads: 8,
            },
            plays: BTreeMap::from([(0, 5), (2, 7), (9, 1)]),
        })
    }

    fn timeline(&self) -> Reply<'_, Option<Vec<Logged<ClusterEvent>>>> {
        let event = |position, change| Logged {
            cluster: ClusterId::from_bytes([1; 16]),
            number: EventNumber {
                position: LogPosition::new(position),
                place: 0,
            },
            at: Timestamp::from_millis(position * 1_000),
            change,
        };
        let node = NodeId::new(3);
        self.answer(vec![
            event(4, ClusterEvent::NodeDown { node }),
            event(6, ClusterEvent::VideoHot { video: TALK }),
        ])
    }
}

fn request(path: &str) -> String {
    format!("GET {path} HTTP/1.1\r\nhost: gateway\r\nconnection: close\r\n\r\n")
}

fn analytics(video: VideoId) -> String {
    format!("/v1/videos/{video}/analytics")
}

async fn ask(counted: Counted, hot: &[VideoId], path: &str) -> Answer {
    let add = |services: &mut video_gateway::Services| {
        services.analytics = Some(Arc::new(counted));
        services.map.hear(News {
            hot: HotList {
                version: LogPosition::new(1),
                videos: hot.iter().copied().collect(),
            },
            ..News::default()
        });
    };
    send_to_admin(add, request(path)).await
}

#[tokio::test]
async fn only_hot_videos_show_their_viewers() {
    let answer = ask(Counted::Everything, &[TALK, NEW], VIEWERS).await;
    let expected = format!(r#"{{"viewers":{{"{TALK}":1,"{NEW}":2}}}}"#);
    assert_eq!((answer.status, answer.body), (200, expected));
    let answer = ask(Counted::Everything, &[], VIEWERS).await;
    assert_eq!((answer.status, &*answer.body), (200, r#"{"viewers":{}}"#));
}

#[tokio::test]
async fn a_video_has_its_views_and_the_plays_of_every_segment() {
    let answer = ask(Counted::Everything, &[], &analytics(TALK)).await;
    let expected = r#"{"viewers":4,"views":6,"stalls":2,"stalled_millis":900,"downloads":8,"watched_seconds":72,"plays":[5,0,7]}"#;
    assert_eq!((answer.status, &*answer.body), (200, expected));
}

/// It already has views, because somebody may play the file as it was uploaded.
#[tokio::test]
async fn what_cannot_be_streamed_yet_has_no_segments() {
    let answer = ask(Counted::Everything, &[], &analytics(NEW)).await;
    let expected = r#"{"viewers":null,"views":6,"stalls":2,"stalled_millis":900,"downloads":8,"watched_seconds":0,"plays":[]}"#;
    assert_eq!((answer.status, &*answer.body), (200, expected));
    let answer = ask(Counted::Everything, &[], &analytics(UNKNOWN)).await;
    answer.assert_refused(404, "no such video");
}

#[tokio::test]
async fn the_timeline_starts_with_the_oldest_event() {
    let answer = ask(Counted::Everything, &[], TIMELINE).await;
    let node = r#"{"at":4000,"change":{"node_down":{"node":3}}}"#;
    let video = format!(r#"{{"at":6000,"change":{{"video_hot":{{"video":"{TALK}"}}}}}}"#);
    let expected = format!(r#"{{"events":[{node},{video}]}}"#);
    assert_eq!((answer.status, answer.body), (200, expected));
}

#[tokio::test(start_paused = true)]
async fn without_counts_there_is_no_answer_but_a_reason() {
    let clock = Env::real().clock;
    for path in [VIEWERS, TIMELINE, &analytics(TALK)] {
        let answer = send_to_admin(|_| {}, request(path)).await;
        answer.assert_refused(503, "has no analytics node");
        for (counted, reason, seconds) in [
            (Counted::TooLittle, "no current numbers", 0),
            (Counted::Unreachable, "does not answer", 0),
            (Counted::Silent, "does not answer", 2),
        ] {
            let start = clock.instant();
            ask(counted, &[TALK], path)
                .await
                .assert_refused(503, reason);
            let waited = clock.instant() - start;
            assert_eq!(waited.as_secs(), seconds, "{path}: {reason}");
            assert!(waited < Duration::from_millis(seconds * 1_000 + 10));
        }
    }
}
