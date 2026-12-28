//! Every node gets the same list of live chunks, and it never lacks a video that was committed
//! before the node asked.

use std::{
    cell::Cell,
    collections::BTreeSet,
    rc::Rc,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use futures_util::future::join_all;
use video_sim::runs::on_every_core;
use video_types::{
    Change, ChunkId, LiveList, LogPosition, NodeId, Outcome, StoreError, UploadId, VideoId,
};

use crate::{
    clients::object,
    lost_nodes::play_five,
    membership::{Act, FOREVER, Script},
    nodes::FIVE,
};

impl Script {
    async fn live_list(
        &self,
        node: NodeId,
        known: Option<LogPosition>,
    ) -> Result<Option<LiveList>, StoreError> {
        let asked = self
            .node(node)
            .ask(async move |node| node.group.live_list(known).await);
        asked.await.unwrap()
    }

    async fn new_video_with_chunk(&self, node: NodeId) -> (VideoId, ChunkId) {
        let upload = self.open_upload(node).await;
        (self.commit(node, upload.id).await, chunk_of(upload.id))
    }

    /// Makes sure that every node gets a list of these chunks, and returns its version.
    async fn all_list(&self, nodes: &[NodeId], chunks: &BTreeSet<ChunkId>) -> LogPosition {
        let mut versions = BTreeSet::new();
        for node in nodes {
            let list = self.live_list(*node, None).await.unwrap().unwrap();
            assert_eq!(list.chunks().collect::<BTreeSet<_>>(), *chunks, "{node}");
            versions.insert(list.version());
        }
        assert_eq!(versions.len(), 1, "{versions:?}");
        versions.pop_first().unwrap()
    }

    async fn nothing_new_since(&self, nodes: &[NodeId], version: LogPosition) {
        for node in nodes {
            let list = self.live_list(*node, Some(version)).await;
            assert_eq!(list.unwrap(), None, "{node}");
        }
    }
}

fn chunk_of(upload: UploadId) -> ChunkId {
    object(upload).chunks()[0]
}

#[test]
fn every_node_gets_the_same_list_and_it_changes_only_with_the_videos() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        play_five(seed, async |script| {
            let leader = script.leader().await;
            // Without any video, nobody can tell whether the list is up to date.
            script.all_list(&FIVE, &BTreeSet::new()).await;
            for node in FIVE {
                let list = script.live_list(node, Some(LogPosition::default())).await;
                assert!(list.unwrap().is_some(), "{node}");
            }
            let (mut chunks, mut videos) = (BTreeSet::new(), Vec::new());
            let mut last = LogPosition::default();
            for node in FIVE {
                let (video, chunk) = script.new_video_with_chunk(node).await;
                chunks.insert(chunk);
                videos.push((video, chunk));
                let version = script.all_list(&FIVE, &chunks).await;
                assert!(version > last);
                script.nothing_new_since(&FIVE, version).await;
                // An upload is not a video yet.
                script.open_upload(node).await;
                script.nothing_new_since(&FIVE, version).await;
                last = version;
            }
            let (video_id, chunk) = videos[2];
            let deleted = script.propose(FIVE[4], Change::DeleteVideo { video_id });
            assert_eq!(deleted.await, Outcome::VideoDeleted(video_id));
            chunks.remove(&chunk);
            let version = script.all_list(&FIVE, &chunks).await;
            assert!(version > last);

            // The next leader has the same version, so nobody needs the list again.
            script.act(Act::Kill(leader));
            script.env.clock.sleep(Duration::from_millis(50)).await;
            script.leader().await;
            let others: Vec<_> = FIVE.into_iter().filter(|node| *node != leader).collect();
            for node in &others {
                let known = Some(version);
                let answer = script.until("the new leader answers", async || {
                    script.live_list(*node, known).await.ok()
                });
                assert_eq!(answer.await, None);
            }
            assert_eq!(script.all_list(&others, &chunks).await, version);
        });
    });
}

/// It still takes itself for the leader, and has a list that was right a moment ago.
#[test]
fn a_leader_that_lost_the_others_gives_no_list() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        play_five(seed, async |script| {
            let old = script.leader().await;
            let (_, first) = script.new_video_with_chunk(old).await;
            let version = script.all_list(&FIVE, &[first].into()).await;
            script.act(Act::CutOff(old, FOREVER));
            let [other, _] = script.others(old);
            for known in [None, Some(version)] {
                let start = script.env.clock.instant();
                let answer = script.live_list(old, known).await;
                assert!(answer.is_err(), "{answer:?}");
                let took = script.env.clock.instant() - start;
                assert!(took < Duration::from_secs(10), "{took:?}");
            }
            let (_, second) = script.new_video_with_chunk(other).await;
            let informed: Vec<_> = FIVE.into_iter().filter(|node| *node != old).collect();
            script.all_list(&informed, &[first, second].into()).await;
            for known in [None, Some(version)] {
                let answer = script.live_list(old, known).await;
                assert!(answer.is_err(), "{answer:?}");
            }
        });
    });
}

/// The leader has written down the entry of a video, but both other nodes died before they got it.
/// A day later they return, and the entry commits. Its time is from before the upload expired.
#[test]
fn no_list_lacks_a_video_that_commits_later_with_an_earlier_time() {
    let seeds: Vec<_> = (0..40).collect();
    let committed = AtomicUsize::new(0);
    on_every_core(&seeds, |&seed| {
        let exists = Rc::new(Cell::new(false));
        let output = Rc::clone(&exists);
        play_five(seed, async move |script| {
            let leader = script.leader().await;
            let others = script.others(leader);
            let upload = script.open_upload(leader).await;
            for other in others {
                script.act(Act::Kill(other));
            }
            script.env.clock.sleep(Duration::from_millis(50)).await;
            assert!(script.try_commit(leader, upload.id).await.is_err());
            for node in &script.nodes {
                node.pass_time(Duration::from_hours(24));
            }
            for other in others {
                script.act(Act::Start(other));
            }

            let mut lists = Vec::new();
            while lists.is_empty() {
                let asked = (0..20).map(async |wait| {
                    script.env.clock.sleep(Duration::from_millis(wait)).await;
                    script.live_list(leader, None).await
                });
                lists.extend(join_all(asked).await.into_iter().flatten().flatten());
            }
            // The next entry settles whether the old one still commits.
            script.open_upload(leader).await;
            let state = script.node(leader).state().unwrap();
            if !state.videos().is_empty() {
                output.set(true);
                let chunk = chunk_of(upload.id);
                let lacking = lists.iter().filter(|list| !list.contains(chunk)).count();
                assert_eq!(lacking, 0, "of {} lists", lists.len());
            }
        });
        committed.fetch_add(exists.get().into(), Ordering::Relaxed);
    });
    assert!(committed.into_inner() > seeds.len() / 2);
}
