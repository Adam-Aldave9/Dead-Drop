//! A node without metadata reads videos while metadata nodes die, hears of deleted ones, and goes
//! on with what it knows without a leader.

use std::{collections::BTreeSet, rc::Rc, sync::Arc, time::Duration};

use video_meta::RemoteGroup;
use video_rpc::KnownMap;
use video_sim::runs::on_every_core;
use video_types::{Change, Metadata, NodeId, NodeState, Outcome, StoreError, Video, VideoId};

use crate::{
    lost_nodes::{DOWN, ROUND, SUSPECT, play_five},
    membership::{Act, FOREVER, Script},
    nodes::{FIVE, addresses},
};

const POLL: Duration = Duration::from_millis(20);
const WITHOUT_METADATA: [NodeId; 2] = [FIVE[3], FIVE[4]];
/// A deleted video may be shown for this long.
const TIME_TO_HEAR: Duration = Duration::from_secs(2);

type Found = Result<Option<Arc<Video>>, StoreError>;

impl Script {
    async fn new_video(&self, node: NodeId) -> VideoId {
        let upload = self.open_upload(node).await;
        self.commit(node, upload.id).await
    }

    async fn look_for(&self, node: NodeId, id: VideoId) -> Found {
        let asked = self
            .node(node)
            .ask(async move |node| node.group.video(id).await);
        asked.await.unwrap()
    }

    async fn list(&self, node: NodeId) -> Result<BTreeSet<VideoId>, StoreError> {
        let asked = self.node(node).ask(async |node| node.group.videos().await);
        let videos = asked.await.unwrap()?;
        Ok(videos.iter().map(|video| video.id).collect())
    }

    async fn delete(&self, node: NodeId, video_id: VideoId) {
        let outcome = self.propose(node, Change::DeleteVideo { video_id }).await;
        assert_eq!(outcome, Outcome::VideoDeleted(video_id));
    }

    async fn has(&self, node: NodeId, video: VideoId) {
        self.until("the node has the video", async || {
            self.look_for(node, video).await.ok().flatten()
        })
        .await;
    }
}

#[derive(Debug, Clone, Copy)]
enum Victim {
    Leader,
    Follower,
}

/// Each video is read for the first time, so the node cannot answer from memory.
#[test]
fn a_node_without_metadata_reads_on_when_a_metadata_node_dies() {
    let runs: Vec<_> = (1..=8)
        .flat_map(|seed| [(seed, Victim::Leader), (seed, Victim::Follower)])
        .collect();
    on_every_core(&runs, |&(seed, victim)| {
        play_five(seed, async move |script| {
            let leader = script.leader().await;
            let mut videos = Vec::new();
            for _ in 0..60 {
                videos.push(script.new_video(leader).await);
            }
            script.env.clock.sleep(Duration::from_secs(2)).await;
            let dying = match victim {
                Victim::Leader => leader,
                Victim::Follower => script.others(leader)[0],
            };
            let clock = &script.env.clock;
            for (number, video) in videos.into_iter().enumerate() {
                if number == 15 {
                    script.act(Act::Kill(dying));
                }
                if number == 45 {
                    script.act(Act::Start(dying));
                }
                let start = clock.instant();
                let found = script.look_for(WITHOUT_METADATA[0], video).await;
                let took = clock.instant() - start;
                assert_eq!(found.unwrap().unwrap().id, video);
                assert!(took < Duration::from_millis(400), "{number}: {took:?}");
            }
        });
    });
}

/// Unlike a dead node, it does not even refuse a connection.
#[test]
fn a_node_without_metadata_does_not_wait_for_a_silent_node() {
    on_every_core(&[1, 2, 3, 4, 5, 6], |&seed| {
        play_five(seed, async |script| {
            let leader = script.leader().await;
            let mut videos = Vec::new();
            for _ in 0..30 {
                videos.push(script.new_video(leader).await);
            }
            script.env.clock.sleep(Duration::from_secs(2)).await;
            let [silent, _] = script.others(leader);
            script.act(Act::Freeze(silent));
            let clock = &script.env.clock;
            for video in videos {
                let start = clock.instant();
                let found = script.look_for(WITHOUT_METADATA[0], video).await;
                let took = clock.instant() - start;
                assert_eq!(found.unwrap().unwrap().id, video);
                assert!(took < Duration::from_millis(400), "{took:?}");
            }

            // Once the leader has noticed and said so, no read has to find out by itself.
            for limit in [SUSPECT, DOWN] {
                clock.sleep(limit + ROUND * 2).await;
                let mut videos = Vec::new();
                for _ in 0..15 {
                    videos.push(script.new_video(leader).await);
                }
                // The first node that is asked then has them all.
                clock.sleep(ROUND).await;
                for video in videos {
                    let start = clock.instant();
                    let found = script.look_for(WITHOUT_METADATA[0], video).await;
                    let took = clock.instant() - start;
                    assert_eq!(found.unwrap().unwrap().id, video);
                    assert!(took < Duration::from_millis(150), "{took:?}");
                }
            }
            let map = script.known_map(WITHOUT_METADATA[0]).await;
            assert_eq!(map.nodes[&silent].state, NodeState::Down);
        });
    });
}

#[test]
fn a_deleted_video_is_soon_gone_on_every_node() {
    let runs: Vec<_> = (1..=12)
        .flat_map(|seed| [(seed, false), (seed, true)])
        .collect();
    on_every_core(&runs, |&(seed, is_one_behind)| {
        play_five(seed, async move |script| {
            let clock = &script.env.clock;
            let leader = script.leader().await;
            let kept = script.new_video(leader).await;
            let deleted = script.new_video(leader).await;
            for node in FIVE {
                script.has(node, kept).await;
                script.has(node, deleted).await;
            }
            clock.sleep(Duration::from_millis(seed * 83)).await;
            let [behind, other] = script.others(leader);
            if is_one_behind {
                // Other nodes can still ask it, and it still has the video.
                script.act(Act::CutLink(leader, behind, FOREVER));
                script.act(Act::CutLink(other, behind, FOREVER));
                clock.sleep(POLL).await;
            }
            script.delete(leader, deleted).await;
            let start = clock.instant();
            let mut gone = [false; 2];
            while clock.instant() - start < TIME_TO_HEAR * 3 {
                for (node, gone) in WITHOUT_METADATA.into_iter().zip(&mut gone) {
                    let passed = clock.instant() - start;
                    let listed = script.list(node).await.unwrap();
                    assert!(listed.contains(&kept));
                    let found = script.look_for(node, deleted).await;
                    let is_shown = found.unwrap().is_some();
                    assert!(!(*gone && is_shown), "it came back after {passed:?}");
                    *gone |= !is_shown;
                    if passed > TIME_TO_HEAR {
                        assert!(*gone, "still there after {passed:?}");
                        assert!(!listed.contains(&deleted), "listed after {passed:?}");
                    }
                }
                clock.sleep(POLL).await;
            }
        });
    });
}

/// The nodes ask for it before they hear of a change, and one metadata node still has it.
#[test]
fn a_video_that_was_not_found_does_not_come_back() {
    on_every_core(&(1..=12).collect::<Vec<_>>(), |&seed| {
        play_five(seed, async move |script| {
            let clock = &script.env.clock;
            let leader = script.leader().await;
            let deleted = script.new_video(leader).await;
            let [behind, other] = script.others(leader);
            for node in [behind, other] {
                script.has(node, deleted).await;
            }
            clock
                .sleep(TIME_TO_HEAR + Duration::from_millis(seed * 83))
                .await;
            script.act(Act::CutLink(leader, behind, FOREVER));
            script.act(Act::CutLink(other, behind, FOREVER));
            clock.sleep(POLL).await;
            script.delete(leader, deleted).await;
            let mut gone = [false; 2];
            for _ in 0..100 {
                for (node, gone) in WITHOUT_METADATA.into_iter().zip(&mut gone) {
                    let is_shown = script.look_for(node, deleted).await.unwrap().is_some();
                    assert!(!(*gone && is_shown), "it came back");
                    *gone |= !is_shown;
                }
                clock.sleep(POLL).await;
            }
            assert_eq!(gone, [true; 2]);
        });
    });
}

#[test]
fn a_node_without_metadata_sees_its_own_changes_at_once() {
    on_every_core(&[1, 2, 3, 4, 5, 6, 7, 8], |&seed| {
        play_five(seed, async |script| {
            let [node, _] = WITHOUT_METADATA;
            for _ in 0..10 {
                let video = script.new_video(node).await;
                assert!(script.list(node).await.unwrap().contains(&video));
                assert!(script.look_for(node, video).await.unwrap().is_some());
                script.delete(node, video).await;
                assert!(!script.list(node).await.unwrap().contains(&video));
                assert_eq!(script.look_for(node, video).await.unwrap(), None);
            }
        });
    });
}

#[test]
fn a_node_without_metadata_shows_what_it_knows_while_no_metadata_node_answers() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        play_five(seed, async |script| {
            let clock = &script.env.clock;
            let [node, _] = WITHOUT_METADATA;
            let leader = script.leader().await;
            let known = script.new_video(leader).await;
            script.has(node, known).await;
            assert_eq!(script.list(node).await.unwrap(), [known].into());
            // The node hears that something has changed, but reads neither video again.
            let unknown = script.new_video(leader).await;
            clock.sleep(Duration::from_secs(2)).await;
            for node in script.nodes.iter().take(3) {
                script.act(Act::Kill(node.id));
            }
            clock.sleep(POLL).await;
            for _ in 0..5 {
                let start = clock.instant();
                let found = script.look_for(node, known).await;
                assert_eq!(found.unwrap().unwrap().id, known);
                assert_eq!(script.list(node).await.unwrap(), [known].into());
                let refused = script.look_for(node, unknown).await;
                assert!(
                    matches!(refused, Err(StoreError::Unavailable(_))),
                    "{refused:?}"
                );
                let took = clock.instant() - start;
                assert!(took < Duration::from_secs(5), "{took:?}");
                clock.sleep(Duration::from_secs(1)).await;
            }
        });
    });
}

/// The leader dies before the node without metadata hears of the change.
#[test]
fn the_next_leader_says_that_a_video_was_deleted() {
    on_every_core(&(1..=12).collect::<Vec<_>>(), |&seed| {
        play_five(seed, async |script| {
            let clock = &script.env.clock;
            let [node, _] = WITHOUT_METADATA;
            let leader = script.leader().await;
            let kept = script.new_video(leader).await;
            let deleted = script.new_video(leader).await;
            for video in [kept, deleted] {
                script.has(node, video).await;
            }
            script.delete(leader, deleted).await;
            script.act(Act::Kill(leader));
            clock.sleep(POLL).await;
            let mut led_since = None;
            loop {
                let found = script.look_for(node, kept).await;
                assert_eq!(found.unwrap().unwrap().id, kept);
                let found = script.look_for(node, deleted).await;
                if let Ok(None) = found {
                    break;
                }
                let leads = script.others(leader).map(|other| script.node(other));
                for other in leads {
                    if other.ask(async |node| node.leads()).await == Some(true) {
                        led_since.get_or_insert(clock.instant());
                    }
                }
                let since = led_since.map(|since| clock.instant() - since);
                assert!(since.is_none_or(|since| since < TIME_TO_HEAR), "{found:?}");
                clock.sleep(POLL).await;
            }
        });
    });
}

/// It still takes itself for the leader, and the node without metadata has always asked it first.
#[test]
fn a_leader_that_was_replaced_cannot_hide_a_change() {
    on_every_core(&(1..=8).collect::<Vec<_>>(), |&seed| {
        play_five(seed, async |script| {
            let clock = &script.env.clock;
            let old = script.leader().await;
            let deleted = script.new_video(old).await;
            for node in WITHOUT_METADATA {
                script.has(node, deleted).await;
            }
            let others = script.others(old);
            for other in others {
                script.act(Act::CutLink(old, other, FOREVER));
            }
            script
                .until("another node leads", async || {
                    let node = script.node(others[0]);
                    let status = node.ask(async |node| node.group.status().await).await?;
                    status.ok()?.leader.filter(|leader| *leader != old)
                })
                .await;
            script.delete(others[0], deleted).await;
            clock.sleep(TIME_TO_HEAR).await;
            for _ in 0..50 {
                for node in WITHOUT_METADATA {
                    let found = script.look_for(node, deleted).await;
                    assert!(!matches!(found, Ok(Some(_))), "{found:?}");
                    assert_eq!(script.list(node).await.unwrap(), [].into());
                }
                clock.sleep(POLL * 5).await;
            }
            let found = script.look_for(WITHOUT_METADATA[0], deleted).await;
            assert_eq!(found.unwrap(), None);
        });
    });
}

#[test]
fn a_node_that_is_only_a_gateway_hears_all_news_but_is_not_on_the_map() {
    on_every_core(&[1, 2, 3], |&seed| {
        play_five(seed, async |script| {
            let clock = &script.env.clock;
            let map = Arc::new(KnownMap::new(script.env.clone()));
            let gateway = RemoteGroup::new(script.env.clone(), &addresses(), Arc::clone(&map));
            let gateway = Rc::new(gateway.unwrap());
            let asking = Rc::clone(&gateway);
            tokio::task::spawn_local(async move { asking.keep_asking_for_news().await });

            let leader = script.leader().await;
            let video = script.new_video(leader).await;
            let find = async || gateway.video(video).await.ok().flatten();
            script.until("the gateway finds the video", find).await;
            script.delete(leader, video).await;
            clock.sleep(TIME_TO_HEAR).await;
            assert_eq!(gateway.video(video).await.unwrap(), None);
            assert_eq!(gateway.videos().await.unwrap(), []);

            let [lost, _] = WITHOUT_METADATA;
            script.act(Act::Kill(lost));
            clock.sleep(Duration::from_secs(8)).await;
            assert_eq!(*map.suspects(), [lost].into());
            assert!(map.current().nodes.keys().eq(&FIVE));
            assert_eq!(*map.current(), script.map(&[leader], 5).await);
        });
    });
}
