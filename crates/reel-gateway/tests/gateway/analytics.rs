use std::{collections::BTreeMap, future::pending, sync::Arc, time::Duration};

use reel_env::Env;
use reel_types::{
    Analytics, ClusterEvent, ClusterId, EventNumber, HotList, LogPosition, Logged, News, NodeId,
    Reply, StoreError, Timestamp, VideoId,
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

    fn plays(&self, video: VideoId) -> Reply<'_, Option<BTreeMap<u32, u64>>> {
        assert_eq!(video, TALK);
        self.answer(BTreeMap::from([(0, 5), (2, 7), (9, 1)]))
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

fn replays(video: VideoId) -> String {
    format!("/v1/videos/{video}/replays")
}

async fn ask(counted: Counted, hot: &[VideoId], path: &str) -> Answer {
    let add = |services: &mut reel_gateway::Services| {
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
async fn every_segment_has_its_plays() {
    let answer = ask(Counted::Everything, &[], &replays(TALK)).await;
    assert_eq!(
        (answer.status, &*answer.body),
        (200, r#"{"plays":[5,0,7]}"#)
    );
}

#[tokio::test]
async fn only_what_can_be_streamed_has_plays() {
    let answer = ask(Counted::Everything, &[], &replays(UNKNOWN)).await;
    answer.assert_refused(404, "no such video");
    let answer = ask(Counted::Everything, &[], &replays(NEW)).await;
    answer.assert_refused(404, "ready to stream");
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
    for path in [VIEWERS, TIMELINE, &replays(TALK)] {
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
