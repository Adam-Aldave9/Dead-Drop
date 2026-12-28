//! What a node fetches, from whom, and when.

use video_sim::runs::on_every_core;

use super::*;

const SIZE: usize = 1_000;
const ALL: ClusterMapOf = ClusterMapOf(1, &NODES, &[]);

/// The arguments of [`map`], for constants.
struct ClusterMapOf(u64, &'static [u64], &'static [u64]);

impl ClusterMapOf {
    fn get(&self) -> ClusterMap {
        map(self.0, self.1, self.2)
    }
}

#[test]
fn a_home_fetches_what_it_lacks_and_nobody_else_does() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        let (map, live) = (ALL.get(), chunks(0..40, SIZE));
        let mut setup = Setup::new(seed, map.clone());
        // The last home of every chunk has missed the write.
        for (id, data) in &live {
            for home in &homes(&map, *id)[..2] {
                setup.put(*home, [(*id, data.clone())]);
            }
        }
        setup.play(async move |script| {
            script.leader.says(1, live.keys().copied());
            // Nothing tells the nodes, so this is up to the next round.
            let limit = EVERY + SOON;
            let all_there = || script.all_have(&map, &live);
            script
                .until(limit, "all homes have all chunks", all_there)
                .await;
            for id in live.keys() {
                let homes = homes(&map, *id);
                for node in &script.nodes {
                    let unused_for = node.unused_for(*id);
                    let expected = homes.contains(&node.number);
                    assert_eq!(unused_for.is_some(), expected, "node {}", node.number);
                    if node.number == homes[2] {
                        assert!(unused_for >= Some(UNUSED), "{unused_for:?}");
                    } else if expected {
                        assert!(unused_for < Some(limit), "{unused_for:?}");
                    }
                }
            }
            let mut reads: Vec<_> = script.reads().into_iter().map(|(_, id)| id).collect();
            reads.sort();
            assert_eq!(reads, live.keys().copied().collect::<Vec<_>>());

            // From now on, no node lacks anything.
            script.wait(EVERY).await;
            let before = script.questions();
            script.wait(EVERY * 3).await;
            assert_eq!(script.questions(), before);
        });
    });
}

#[test]
fn a_lost_node_is_made_up_for_as_soon_as_it_is_down() {
    on_every_core(&NODES, |&lost| {
        let (before, live) = (ALL.get(), chunks(0..60, SIZE));
        let mut setup = Setup::new(lost, before.clone());
        setup.put_on_homes(&before, &live);
        setup.play(async move |script| {
            script.leader.says(1, live.keys().copied());
            script.wait(EVERY + SOON).await;
            assert_eq!(script.questions(), 0);

            script.act(Act::Lose(lost, CrashKind::PowerCut));
            script.wait(POLL).await;
            let others: Vec<_> = NODES.into_iter().filter(|node| *node != lost).collect();
            let after = map(2, &others, &[lost]);
            script.tell(&others, &after);
            let all_there = || script.all_have(&after, &live);
            script
                .until(SOON, "all chunks have three homes", all_there)
                .await;
        });
    });
}

/// It may only be the leader that cannot reach it.
#[test]
fn a_node_that_is_marked_down_can_have_the_only_copy() {
    let (map, live) = (map(1, &NODES[..4], &NODES[4..]), chunks(0..10, SIZE));
    let mut setup = Setup::new(1, map.clone());
    setup.put(NODES[4], live.clone());
    setup.play(async move |script| {
        script.leader.says(1, live.keys().copied());
        let all_there = || script.all_have(&map, &live);
        let limit = EVERY + SOON;
        script
            .until(limit, "all homes have all chunks", all_there)
            .await;
    });
}

#[test]
fn a_chunk_that_no_node_has_is_fetched_once_one_returns_with_it() {
    let (map, live) = (ALL.get(), chunks(0..10, SIZE));
    let rare = *live
        .keys()
        .find(|id| !homes(&map, **id).contains(&5))
        .unwrap();
    let mut setup = Setup::new(1, map.clone());
    setup.put(5, live.clone());
    setup.play(async move |script| {
        script.act(Act::Lose(5, CrashKind::Kill));
        script.wait(POLL).await;
        script.leader.says(1, live.keys().copied());
        script.wait(EVERY * 2).await;
        assert_eq!(script.reads(), []);
        assert!(script.questions() > 0);
        assert!(!script.node(homes(&map, rare)[0]).has(rare));

        script.act(Act::Start(5));
        let all_there = || script.all_have(&map, &live);
        let limit = EVERY + SOON;
        script
            .until(limit, "all homes have all chunks", all_there)
            .await;
    });
}

#[test]
fn chunks_with_the_fewest_copies_come_first() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        // With three nodes, each of them needs every chunk, and only node 1 lacks any.
        let (map, live) = (map(1, &[1, 2, 3], &[4]), chunks(0..60, SIZE));
        let is_rare = |id: &ChunkId| id.as_bytes()[31].is_multiple_of(3);
        let common = live.clone().into_iter().filter(|(id, _)| !is_rare(id));
        let mut setup = Setup::new(seed, map.clone());
        setup.put(2, live.clone());
        setup.put(3, live.clone());
        setup.put(4, common);
        setup.play(async move |script| {
            script.leader.says(1, live.keys().copied());
            let all_there = || script.all_have(&map, &live);
            script
                .until(EVERY + SOON, "all chunks are there", all_there)
                .await;
            let reads: Vec<_> = script.reads().into_iter().map(|(_, id)| id).collect();
            assert_eq!(reads.len(), live.len());
            let last_rare = reads.iter().rposition(is_rare).unwrap();
            let early = reads[..last_rare].iter().filter(|id| !is_rare(id));
            // A few are on their way at the same time.
            assert!(early.count() < FETCHES, "{reads:?}");
            assert!(last_rare > FETCHES && last_rare < reads.len() - FETCHES);
        });
    });
}

#[test]
fn a_node_fetches_nothing_before_it_has_a_list() {
    let (map, live) = (ALL.get(), chunks(0..10, SIZE));
    let mut setup = Setup::new(1, map.clone());
    setup.put(1, live.clone());
    setup.play(async move |script| {
        script.wait(EVERY * 2).await;
        assert_eq!((script.questions(), script.reads()), (0, vec![]));
        script.leader.says(1, live.keys().copied());
        let all_there = || script.all_have(&map, &live);
        script
            .until(SOON, "all homes have all chunks", all_there)
            .await;
    });
}

#[test]
fn repair_needs_no_leader_once_the_nodes_have_the_list_and_the_map() {
    on_every_core(&NODES, |&lost| {
        let (before, live) = (ALL.get(), chunks(0..60, SIZE));
        let mut setup = Setup::new(lost, before.clone());
        setup.put_on_homes(&before, &live);
        setup.play(async move |script| {
            script.leader.says(1, live.keys().copied());
            script.wait(EVERY + SOON).await;

            script.leader.vanishes();
            script.act(Act::Lose(lost, CrashKind::Kill));
            script.wait(POLL).await;
            let others: Vec<_> = NODES.into_iter().filter(|node| *node != lost).collect();
            let after = map(2, &others, &[lost]);
            script.tell(&others, &after);
            let all_there = || script.all_have(&after, &live);
            script
                .until(SOON, "all chunks have three homes", all_there)
                .await;
        });
    });
}

#[test]
fn nobody_fetches_a_deleted_video_once_it_has_the_new_list() {
    on_every_core(&NODES, |&away| {
        let map = ALL.get();
        let (deleted, kept, later) = (
            chunks(0..30, SIZE),
            chunks(30..60, SIZE),
            chunks(60..90, SIZE),
        );
        let mut setup = Setup::new(away, map.clone());
        setup.put_on_homes(&map, &kept);
        // Only the node that goes away has all of these, so every other home lacks them.
        setup.put(away, deleted.clone());
        for (id, data) in &later {
            let homes = homes(&map, *id).into_iter().filter(|home| *home != away);
            for home in homes {
                setup.put(home, [(*id, data.clone())]);
            }
        }
        setup.play(async move |script| {
            let live = || kept.keys().chain(later.keys()).copied();
            script.act(Act::Lose(away, CrashKind::Kill));
            script.wait(POLL).await;
            script
                .leader
                .says(1, deleted.keys().chain(kept.keys()).copied());
            script.wait(EVERY * 2).await;
            // The others look for the first video, which only the lost node has.
            assert!(script.questions() > 0);
            assert_eq!(script.reads(), []);
            script.leader.says(2, live());
            script.wait(EVERY + SOON).await;

            script.act(Act::Start(away));
            let all_there = || script.all_have(&map, &later);
            script
                .until(EVERY + SOON, "the node has caught up", all_there)
                .await;
            script.wait(EVERY * 2).await;
            assert!(script.all_have(&map, &kept));
            let fetched: BTreeSet<_> = script.reads().into_iter().map(|(_, id)| id).collect();
            assert!(fetched.iter().all(|id| !deleted.contains_key(id)));
            // Its old copies stay until the garbage collection takes them.
            assert!(deleted.keys().all(|id| script.node(away).has(*id)));
        });
    });
}

/// Some chunks move to the new node, and others leave the nodes that were fetching them.
#[test]
fn a_new_map_ends_the_round_and_starts_the_next_one() {
    const LARGE: usize = 200_000;
    let seen = Mutex::new(0);
    on_every_core(&[1, 2, 3, 4, 5, 6], |&seed| {
        let (before, after) = (map(1, &NODES[..4], &[]), map(2, &NODES, &[]));
        let live = chunks(0..80, LARGE);
        let mut setup = Setup::new(seed, before.clone());
        setup.put(4, live.clone());
        let fetched_too_many = Rc::new(Cell::new(0));
        let output = Rc::clone(&fetched_too_many);
        setup.play(async move |script| {
            script.leader.says(1, live.keys().copied());
            // Node 1 has begun, and has much left to do.
            let belongs = |map: &ClusterMap| {
                let ids = live.keys().filter(|id| homes(map, **id).contains(&1));
                ids.copied().collect::<BTreeSet<_>>()
            };
            let (old, new) = (belongs(&before), belongs(&after));
            let has = || old.iter().filter(|id| script.node(1).has(**id)).count();
            script
                .until(EVERY + SOON, "node 1 has some chunks", || has() >= 5)
                .await;
            assert!(has() < old.len() / 2);
            script.tell(&NODES, &after);
            let moved: Vec<_> = old.difference(&new).copied().collect();
            let has_moved = || moved.iter().filter(|id| script.node(1).has(**id)).count();
            let had_moved = has_moved();
            assert!(moved.len() - had_moved > 0, "nothing is left to move");

            let all_there = || script.all_have(&after, &live);
            script
                .until(EVERY - SOON, "all homes have all chunks", all_there)
                .await;
            output.set(has_moved() - had_moved);
        });
        let fetched = fetched_too_many.get();
        // Those that were on their way still arrive.
        assert!(fetched <= FETCHES, "{fetched}");
        *seen.lock().unwrap() += 1;
    });
    assert_eq!(seen.into_inner().unwrap(), 6);
}

/// With such a slow network, a node needs more than one round for all that it lacks.
#[test]
fn a_long_round_ends_in_time_to_hear_of_a_deleted_video() {
    let map = ALL.get();
    let mut kept = chunks(0..600, SIZE);
    // Chunks with equally many copies come in the order of their IDs.
    let last = *kept.keys().nth(kept.len() * 3 / 4).unwrap();
    let deleted = kept.split_off(&last);
    let mut setup = Setup::new(1, map.clone());
    setup.longest_delay = Duration::from_secs(1);
    setup.put(5, kept.clone());
    setup.put(5, deleted.clone());
    setup.play(async move |script| {
        let live = kept.keys().chain(deleted.keys());
        script.leader.says(1, live.copied());
        let has_begun = || !script.reads().is_empty();
        script.until(SOON, "a node has begun", has_begun).await;
        script.leader.says(2, kept.keys().copied());
        script.wait(EVERY - SOON).await;
        assert!(!script.all_have(&map, &kept));

        script.wait(EVERY * 3).await;
        assert!(script.all_have(&map, &kept));
        let reads = script.reads().into_iter();
        let fetched = reads.filter(|(_, id)| deleted.contains_key(id));
        assert_eq!(fetched.count(), 0);
    });
}
