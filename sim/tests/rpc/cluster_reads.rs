//! Reads of chunks whose homes are busy, slow, gone or damaged.

use std::{
    cell::Cell,
    rc::Rc,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use bytes::Bytes;
use video_sim::runs;
use video_types::{
    ChunkId, Chunks, ClusterMap, Homes, MAX_CHUNK_SIZE, News, NodeChunks, NodeId, NodeState,
    StoreError,
};

use super::{
    CALL_TIME,
    cluster_chunks::{
        DELAY, Mood, NODES, SOON, Script, assert_unavailable, go_silent, host, play,
        play_with_delay, start_nodes, vanish,
    },
    data,
};

/// The same as in the client.
const PATIENCE: Duration = Duration::from_millis(150);
const TIME_TO_RECOVER: Duration = Duration::from_secs(5);
/// More than a read of a small chunk takes from several nodes in turn, if none of them is slow.
const AT_ONCE: Duration = Duration::from_millis(140);

impl Script {
    /// Stores a chunk on all of its homes.
    async fn store(&self, size: usize, seed: u8) -> (ChunkId, Bytes) {
        let (id, data) = data(size, seed);
        self.chunks.put(id, data.clone()).await.unwrap();
        self.wait(SOON).await;
        assert_eq!(self.holders(id).await.len(), 3);
        (id, data)
    }

    /// Reads the chunk this many times, and returns how long each read took.
    async fn read(&self, (id, data): &(ChunkId, Bytes), times: usize) -> Vec<Duration> {
        let mut took = Vec::new();
        for _ in 0..times {
            let (read, time) = self.time(self.chunks.get(*id, Homes::Three)).await;
            assert!(read.unwrap().data == *data);
            took.push(time);
        }
        took
    }
}

/// Unlike after a break in the network, everything that was sent to it still arrives.
fn thaw(node: NodeId) {
    turmoil::release("caller", host(node));
}

#[test]
fn reads_are_spread_over_the_homes() {
    for homes in [Homes::Three, Homes::Five] {
        play(NODES, async move |script| {
            let (id, data) = script.store(1_000, 1).await;
            let ranked = script.ranked(id);
            for node in &ranked {
                script.only(*node).put(id, data.clone()).await.unwrap();
            }
            for _ in 0..20 * homes.count() {
                script.chunks.get(id, homes).await.unwrap();
            }
            let reads: Vec<_> = ranked.iter().map(|node| script.reads(*node)).collect();
            let (asked, others) = reads.split_at(homes.count());
            assert!(
                asked.iter().all(|reads| (10..=30).contains(reads)),
                "{homes:?}: {reads:?}"
            );
            assert!(
                others.iter().all(|reads| *reads == 0),
                "{homes:?}: {reads:?}"
            );
        });
    }
}

#[test]
fn a_home_that_still_lacks_its_extra_copy_is_passed_over_at_once() {
    play(NODES, async |script| {
        let (id, data) = script.store(1_000, 1).await;
        let ranked = script.ranked(id);
        for _ in 0..40 {
            let (read, took) = script.time(script.chunks.get(id, Homes::Five)).await;
            let copy = read.unwrap();
            assert_eq!(copy.data, data);
            assert!(ranked[..3].contains(&copy.node), "{}", copy.node);
            assert!(took < AT_ONCE, "{took:?}");
        }
        assert!(ranked[3..].iter().all(|node| script.reads(*node) > 0));
    });
}

#[test]
fn a_read_names_the_node_that_gave_the_copy() {
    for trouble in [
        Mood::Slow(SOON * 5),
        Mood::Broken,
        Mood::Damaging,
        Mood::Lying,
    ] {
        for place in 0..3 {
            play(3, async move |script| {
                let (id, data) = script.store(1_000, 1).await;
                let mut bad = script.homes(id).to_vec();
                let good = bad.remove(place);
                bad.iter().for_each(|home| script.set(*home, trouble));
                for _ in 0..10 {
                    let copy = script.chunks.get(id, Homes::Three).await.unwrap();
                    assert_eq!((copy.node, &copy.data), (good, &data), "{trouble:?}");
                }
                let asked: usize = bad.iter().map(|home| script.reads(*home)).sum();
                assert!(asked > 0, "{trouble:?}: only the good home was asked");
            });
        }
    }
}

#[test]
fn a_suspect_is_asked_only_if_no_other_node_can_help() {
    play(NODES, async |script| {
        let chunk = script.store(1_000, 1).await;
        let [first, second, third] = script.homes(chunk.0);
        script.map.hear(News {
            suspects: [first, second].into(),
            ..News::default()
        });
        script.read(&chunk, 20).await;
        assert_eq!([first, second].map(|home| script.reads(home)), [0, 0]);
        script.set(third, Mood::Broken);
        script.read(&chunk, 1).await;

        script.map.hear(News::default());
        script.set(third, Mood::Normal);
        script.wait(TIME_TO_RECOVER).await;
        script.read(&chunk, 60).await;
        assert!(script.reads(first) > 5 && script.reads(second) > 5);
    });
}

#[test]
fn a_node_that_is_down_is_asked_last_but_its_copies_still_count() {
    play(NODES, async |script| {
        let chunk = data(1_000, 1);
        let ranked = script.ranked(chunk.0);
        let (lost, others) = ranked.split_first().unwrap();
        script
            .only(*lost)
            .put(chunk.0, chunk.1.clone())
            .await
            .unwrap();
        let mut map = ClusterMap::clone(&script.map.current());
        map.epoch = map.epoch.next();
        map.nodes.get_mut(lost).unwrap().state = NodeState::Down;
        script.tell_nodes(&map);
        script.map.learn(map);
        assert_eq!(script.ranked(chunk.0), others);

        // It has the only copy. It may be that only the leader cannot reach it.
        script.read(&chunk, 1).await;
        assert_eq!(script.reads(*lost), 1);
        for node in others {
            assert_eq!(script.reads(*node), 1, "{node}");
        }
        script
            .only(others[3])
            .put(chunk.0, chunk.1.clone())
            .await
            .unwrap();
        script.read(&chunk, 5).await;
        assert_eq!(script.reads(*lost), 1);
    });
}

#[test]
fn a_busy_home_is_asked_only_once_it_is_free_again() {
    play(3, async |script| {
        let chunk = script.store(1_000, 1).await;
        let busy = NodeId::new(1);
        script.set(busy, Mood::Slow(SOON * 3));
        let (other, data) = data(1_000, 2);
        script.chunks.put(other, data).await.unwrap();
        script.wait(Duration::from_millis(50)).await;
        script.set(busy, Mood::Normal);

        script.read(&chunk, 30).await;
        assert_eq!(script.reads(busy), 0);
        script.wait(SOON * 3).await;
        script.read(&chunk, 30).await;
        assert!(script.reads(busy) > 0);
    });
}

#[test]
fn a_home_without_a_good_copy_is_passed_over_at_once() {
    for trouble in [Mood::Broken, Mood::Damaging, Mood::Lying] {
        for bad in 1..=2 {
            play(NODES, async move |script| {
                let chunk = script.store(1_000, 1).await;
                let homes = script.homes(chunk.0);
                for home in &homes[..bad] {
                    script.set(*home, trouble);
                }
                let took = script.read(&chunk, 20).await;
                let slowest = took.into_iter().max().unwrap();
                assert!(slowest < AT_ONCE, "{bad} are {trouble:?}: {slowest:?}");
                let tried = homes[..bad].iter().all(|home| script.reads(*home) > 0);
                assert!(tried, "{bad} are {trouble:?}");
                if trouble != Mood::Damaging {
                    // It goes to the back of the line, so no later read asks it.
                    let asked = homes[..bad].iter().map(|home| script.reads(*home));
                    assert!(asked.eq(vec![1; bad]), "{bad} are {trouble:?}");
                }

                for home in homes {
                    script.set(home, trouble);
                }
                let failed = script.chunks.get(chunk.0, Homes::Three).await;
                let is_right = match (trouble, &failed) {
                    (Mood::Damaging, Err(StoreError::NotFound(id))) => *id == chunk.0,
                    (Mood::Broken, Err(StoreError::Failed(_))) => true,
                    (Mood::Lying, Err(StoreError::WrongHash(id))) => *id == chunk.0,
                    _ => false,
                };
                assert!(is_right, "all are {trouble:?}: {failed:?}");
            });
        }
    }
}

#[test]
fn a_copy_is_found_wherever_it_is() {
    play(NODES, async |script| {
        for place in 0..NODES as usize {
            let chunk = data(1_000, place as u8);
            let ranked = script.ranked(chunk.0);
            script
                .only(ranked[place])
                .put(chunk.0, chunk.1.clone())
                .await
                .unwrap();
            let before: Vec<_> = ranked.iter().map(|node| script.reads(*node)).collect();
            let (read, took) = script.time(script.chunks.get(chunk.0, Homes::Three)).await;
            let copy = read.unwrap();
            assert_eq!((copy.node, copy.data), (ranked[place], chunk.1));
            assert!(took < AT_ONCE, "{took:?}");
            // The homes come in any order, and the others in that of the ranking.
            for (node, before) in ranked.iter().zip(before).skip(place.max(2) + 1) {
                assert_eq!(script.reads(*node), before);
            }
        }
        let nowhere = script.chunks.get(ChunkId::of(b"nowhere"), Homes::Three);
        let nowhere = nowhere.await;
        assert!(
            matches!(nowhere, Err(StoreError::NotFound(_))),
            "{nowhere:?}"
        );
    });
}

#[test]
fn a_slow_or_silent_home_makes_one_read_wait_a_moment() {
    for is_silent in [false, true] {
        play(3, async move |script| {
            let chunk = script.store(1_000, 1).await;
            let node = NodeId::new(1);
            if is_silent {
                go_silent(node);
            } else {
                script.set(node, Mood::Slow(SOON * 5));
            }
            let took = script.read(&chunk, 40).await;
            let slowest = took.iter().max().unwrap();
            assert!(*slowest < PATIENCE + AT_ONCE, "{slowest:?}");
            let waits = took.iter().filter(|took| **took >= PATIENCE).count();
            assert_eq!(waits, 1, "{took:?}");

            thaw(node);
            script.set(node, Mood::Normal);
            script.wait(TIME_TO_RECOVER).await;
            let before = script.reads(node);
            script.read(&chunk, 40).await;
            assert!(script.reads(node) > before);
        });
    }
}

#[test]
fn a_home_that_goes_silent_halfway_costs_no_more_than_that() {
    let delays: Vec<_> = (0..=300).step_by(10).map(Duration::from_millis).collect();
    runs::on_every_core(&delays, |after| {
        let after = *after;
        play(3, async move |script| {
            let chunk = script.store(MAX_CHUNK_SIZE as usize, 1).await;
            let usual = script.read(&chunk, 5).await.into_iter().max().unwrap();
            let homes = script.homes(chunk.0);
            let before = homes.map(|home| script.reads(home));
            let silence = async {
                script.wait(after).await;
                let mut asked = homes.into_iter().zip(before);
                let asked = asked.find(|(home, before)| script.reads(*home) > *before);
                go_silent(asked.map_or(homes[0], |(home, _)| home));
            };
            let (took, ()) = tokio::join!(script.read(&chunk, 1), silence);
            let limit = usual * 2 + PATIENCE;
            assert!(took[0] <= limit, "after {after:?}: {took:?}, not {limit:?}");
        });
    });
}

#[test]
fn a_chunk_that_keeps_arriving_is_not_asked_for_twice() {
    let slow_network = Duration::from_millis(60);
    play_with_delay(slow_network, 3, async |script| {
        let chunk = script.store(MAX_CHUNK_SIZE as usize, 1).await;
        let took = script.read(&chunk, 10).await;
        assert!(took.iter().all(|took| *took > PATIENCE), "{took:?}");
        let reads = script.homes(chunk.0).map(|home| script.reads(home));
        assert_eq!(reads.iter().sum::<usize>(), took.len(), "{reads:?}");
    });
}

/// Kills the node that sends the chunk, this long after the read began. Returns how long the read
/// took, and whether the node was needed until then.
fn die_while_sending(after: Duration) -> (Duration, bool) {
    let mut sim = video_sim::builder(1).max_message_latency(DELAY).build();
    let nodes = start_nodes(&mut sim, 3);
    let (reading, took) = (Rc::new(Cell::new(false)), Rc::new(Cell::new(None)));
    let (started, output) = (Rc::clone(&reading), Rc::clone(&took));
    let script = Rc::clone(&nodes);
    sim.client("caller", async move {
        let script = Script::new(script, 3);
        let chunk = script.store(MAX_CHUNK_SIZE as usize, 1).await;
        started.set(true);
        output.set(Some(script.read(&chunk, 1).await[0]));
        Ok(())
    });
    while !reading.get() {
        sim.step().unwrap();
    }
    let start = sim.elapsed();
    while sim.elapsed() < start + after {
        sim.step().unwrap();
    }
    let sender = nodes.iter().position(|node| node.reads() > 0);
    let was_sending = took.get().is_none() && sender.is_some();
    sim.crash(host(NodeId::new(sender.unwrap_or(0) as u64 + 1)));
    sim.run().unwrap();
    (took.get().unwrap(), was_sending)
}

#[test]
fn a_home_that_dies_halfway_is_replaced_at_once() {
    let (usual, _) = die_while_sending(SOON * 5);
    let delays: Vec<_> = (0..=300).step_by(5).map(Duration::from_millis).collect();
    let deaths = AtomicUsize::new(0);
    runs::on_every_core(&delays, |after| {
        let (took, was_sending) = die_while_sending(*after);
        assert!(took < usual * 2 + AT_ONCE, "after {after:?}: {took:?}");
        deaths.fetch_add(usize::from(was_sending), Ordering::Relaxed);
    });
    let deaths = deaths.into_inner();
    println!("a read takes {usual:?}, and {deaths} nodes died during one");
    assert!(deaths > 10, "{deaths}");
}

#[test]
fn a_home_that_fails_once_is_asked_again_if_no_other_can_help() {
    play(3, async |script| {
        let chunk = script.store(1_000, 1).await;
        for home in script.homes(chunk.0) {
            script.set(home, Mood::BrokenOnce);
        }
        let took = script.read(&chunk, 1).await;
        assert!(took[0] < AT_ONCE, "{took:?}");
    });
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Trouble {
    None,
    Gone,
    Silent,
    Mood(Mood),
}

const TROUBLES: [Trouble; 6] = [
    Trouble::None,
    Trouble::Gone,
    Trouble::Silent,
    Trouble::Mood(Mood::Slow(Duration::from_secs(5))),
    Trouble::Mood(Mood::Broken),
    Trouble::Mood(Mood::Damaging),
];

#[test]
fn a_read_succeeds_as_long_as_one_good_copy_can_be_reached() {
    let mut all = Vec::new();
    for first in TROUBLES {
        for second in TROUBLES {
            all.extend(TROUBLES.map(|third| [first, second, third]));
        }
    }
    runs::on_every_core(&all, |troubles| {
        let troubles = *troubles;
        play(3, async move |script| {
            let (id, data) = script.store(1_000, 1).await;
            for (home, trouble) in script.homes(id).into_iter().zip(troubles) {
                match trouble {
                    Trouble::None => {}
                    Trouble::Gone => vanish(home),
                    Trouble::Silent => go_silent(home),
                    Trouble::Mood(mood) => script.set(home, mood),
                }
            }
            let (read, took) = script.time(script.chunks.get(id, Homes::Three)).await;
            let read = read.map(|copy| copy.data);
            let is_slow = |trouble: &Trouble| matches!(trouble, Trouble::Mood(Mood::Slow(_)));
            let is_lost = |trouble: &Trouble| matches!(trouble, Trouble::Gone | Trouble::Silent);
            if troubles.contains(&Trouble::None) {
                assert!(read.unwrap() == data);
                assert!(took < PATIENCE * 2 + AT_ONCE, "{troubles:?}: {took:?}");
            } else if troubles.iter().any(is_slow) {
                assert!(read.unwrap() == data);
                assert!(took < SOON * 6, "{troubles:?}: {took:?}");
            } else {
                assert!(took < CALL_TIME * 2 + SOON, "{troubles:?}: {took:?}");
                if troubles.iter().any(is_lost) {
                    assert_unavailable(read);
                } else {
                    assert!(read.is_err(), "{troubles:?}");
                }
            }
        });
    });
}
