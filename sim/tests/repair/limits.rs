//! Repair stops at a full disk, and leaves most of the network to playback.

use video_sim::runs::on_every_core;

use super::*;

const MEGABYTE: usize = 1_000_000;
/// By the outline.
const BYTES_PER_SECOND: f64 = 50_000_000.0;

/// Almost no delay, so that only the limit slows repair down.
const NO_DELAY: Duration = Duration::from_millis(1);

fn time_for(bytes: usize) -> Duration {
    Duration::from_secs_f64(bytes as f64 / BYTES_PER_SECOND)
}

#[test]
fn a_full_node_goes_on_without_the_chunks_that_do_not_fit() {
    const SIZE: usize = 1_000;
    const FIT: usize = 7;
    on_every_core(&[1, 2, 3, 4], |&seed| {
        let (map, live) = (map(1, &[1, 2, 3], &[]), chunks(0..60, SIZE));
        let mut setup = Setup::new(seed, map);
        for node in [2, 3] {
            setup.put(node, live.clone());
        }
        setup.play(async move |script| {
            let node = script.node(1);
            node.capacity.set((FIT * SIZE + SIZE / 2) as u64);
            script.act(Act::Lose(1, CrashKind::Kill));
            script.wait(POLL).await;
            script.act(Act::Start(1));
            script
                .until(SOON, "the node is back", || node.running.borrow().is_some())
                .await;
            script.leader.says(1, live.keys().copied());
            let stored = || live.keys().filter(|id| node.has(**id)).count();
            script
                .until(EVERY + SOON, "the node is full", || stored() == FIT)
                .await;
            script.wait(SOON).await;
            // One round tries no more than a few that do not fit, and so does the next.
            assert!(
                script.reads().len() <= FIT + FETCHES,
                "{}",
                script.reads().len()
            );
            script.wait(EVERY).await;
            assert!(script.reads().len() <= FIT + FETCHES * 2);
            assert_eq!(stored(), FIT);
            for (id, data) in live.iter().filter(|(id, _)| node.has(**id)) {
                assert!(script.read(1, *id).await.unwrap() == data);
            }

            // With more room, it fetches the rest.
            node.capacity.set(NO_LIMIT);
            script.act(Act::Lose(1, CrashKind::Kill));
            script.wait(POLL).await;
            script.act(Act::Start(1));
            let has_all = || stored() == live.len();
            script
                .until(EVERY + SOON, "the node has all chunks", has_all)
                .await;
        });
    });
}

#[test]
fn a_node_fetches_at_most_50_megabytes_a_second() {
    const CHUNKS: u32 = 40;
    let (map, live) = (map(1, &[1, 2, 3, 4, 5], &[]), chunks(0..CHUNKS, MEGABYTE));
    let mut setup = Setup::new(1, map.clone());
    setup.longest_delay = NO_DELAY;
    // Four nodes could send much more than that together.
    for node in [2, 3, 4, 5] {
        setup.put(node, live.clone());
    }
    setup.play(async move |script| {
        script.leader.says(1, live.keys().copied());
        let mine = live
            .keys()
            .filter(|id| homes(&map, **id).contains(&1))
            .count();
        let stored = || live.keys().filter(|id| script.node(1).has(**id)).count();
        script
            .until(EVERY + SOON, "the first chunk is there", || stored() > 0)
            .await;
        let took = script
            .until(SOON, "all are there", || stored() == mine)
            .await;
        println!("{mine} MB took {took:?}");
        assert!(took >= time_for((mine - FETCHES) * MEGABYTE), "{took:?}");
        assert!(took < time_for(mine * MEGABYTE) * 2, "{took:?}");
    });
}

#[test]
fn a_node_sends_at_most_50_megabytes_a_second_for_repair_and_playback_does_not_wait() {
    const CHUNKS: u32 = 15;
    let (map, live) = (map(1, &NODES, &[]), chunks(0..CHUNKS, MEGABYTE));
    let mut setup = Setup::new(1, map.clone());
    setup.longest_delay = NO_DELAY;
    setup.put(5, live.clone());
    setup.play(async move |script| {
        script.leader.says(1, live.keys().copied());
        let has_sent = |chunks: usize| script.reads_from(5).len() >= chunks;
        script
            .until(SOON, "node 5 sends a chunk", || has_sent(1))
            .await;
        let start = script.env.clock.instant();
        script
            .until(SOON, "node 5 sends more", || has_sent(8))
            .await;
        // A player reads from the same node while many chunks wait for their turn.
        let (player, asked) = (script.env.clock.instant(), *live.keys().next().unwrap());
        script.read(5, asked).await.unwrap();
        let read_took = script.env.clock.instant() - player;
        assert!(read_took < Duration::from_millis(120), "{read_took:?}");

        let all_there = || script.all_have(&map, &live);
        script
            .until(SOON, "all homes have all chunks", all_there)
            .await;
        let took = script.env.clock.instant() - start;
        // One read was the player's.
        let sent = script.reads_from(5).len() - 1;
        println!("{sent} MB took {took:?}, and the player waited {read_took:?}");
        assert!(sent > 20, "{sent}");
        assert!(took >= time_for((sent - 1) * MEGABYTE), "{took:?}");
    });
}
