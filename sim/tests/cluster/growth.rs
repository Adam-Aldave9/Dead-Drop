//! Nodes join while videos play, so most chunks get new homes.

use std::{
    cell::Cell,
    rc::Rc,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use reel_env::{Env, sim::SimDisk};
use reel_meta::SilenceLimits;
use reel_sim::{dice::Dice, runs::on_every_core};
use reel_types::{NodeId, api::VideoInfo};

use crate::{
    gateway::{PART, Proposals},
    lost_nodes::{DOWN, ROUND, SUSPECT},
    membership::{Act, play_with},
    nodes::{Cluster, NODES, Running, SEVEN},
    repair::{EVERY, Library, SOON, all_homes_have},
    uploads::Putter,
};

const PLAYERS: u64 = 3;

fn play(seed: u64, test: impl AsyncFnOnce(Library) + 'static) {
    let silence = SilenceLimits::new(SUSPECT, DOWN).unwrap();
    let start = |sim: &mut turmoil::Sim<'_>| {
        Cluster::start_growing(sim, seed, PART, &Proposals::default(), silence)
    };
    play_with(seed, start, async move |script| {
        test(Library::new(script, seed, NODES.len()).await).await;
    });
}

/// Plays random videos through these nodes until the work is done. No read may fail.
async fn while_videos_play<T>(
    seed: u64,
    videos: &[(VideoInfo, Vec<u8>)],
    gateways: &[NodeId],
    work: impl Future<Output = T>,
) -> T {
    let is_done = &Cell::new(false);
    let player = async |number: u64| {
        let dice = Dice::new(!seed.rotate_left(8) ^ number);
        let env = Env::simulated(!seed.rotate_left(24) ^ (number + 20), SimDisk::new());
        let mut plays = 0;
        while !is_done.get() {
            let gateway = *dice.pick(gateways);
            let putter = Putter {
                env: env.clone(),
                gateway,
            };
            let (video, data) = dice.pick(videos);
            assert!(putter.play(video).await == *data, "{video:?}");
            plays += 1;
        }
        assert!(plays > 10, "{plays}");
    };
    let players = futures_util::future::join_all((0..PLAYERS).map(player));
    let work = async {
        let result = work.await;
        is_done.set(true);
        result
    };
    tokio::join!(work, players).0
}

#[test]
fn a_cluster_grows_from_three_to_seven_nodes_while_videos_play() {
    let seeds: Vec<u64> = (1..=20).collect();
    on_every_core(&seeds, |&seed| {
        play(seed, async move |mut library| {
            for gateway in NODES {
                library.upload(gateway).await;
            }
            let script = Rc::clone(&library.script);
            let dice = Dice::new(!seed);
            let videos = library.videos.clone();
            let grow = async {
                for node in &SEVEN[NODES.len()..] {
                    script.act(Act::Start(*node));
                    script.env.clock.sleep(dice.millis(0..2_000)).await;
                    library.upload(*dice.pick(&NODES)).await;
                }
                script.map(&SEVEN, SEVEN.len()).await;
                library
                    .until_all_have_three_copies(&SEVEN, EVERY + SOON)
                    .await;
            };
            while_videos_play(seed, &videos, &NODES, grow).await;
            library.play_all(&SEVEN).await;
        });
    });
}

/// The victim is one of the new nodes, or one that has chunks which the new nodes still need.
#[test]
fn a_node_dies_while_chunks_move_to_two_new_ones() {
    let [first, second] = [SEVEN[3], SEVEN[4]];
    let mut runs = Vec::new();
    for victim in [NODES[1], NODES[2], first, second] {
        for (seed, after) in (1..).zip((0..300).step_by(30)) {
            runs.push((seed, victim, Duration::from_millis(after)));
        }
    }
    let (during, later) = (AtomicUsize::new(0), AtomicUsize::new(0));
    on_every_core(&runs, |&(seed, victim, after)| {
        let has_moved = Rc::new(Cell::new(false));
        let output = Rc::clone(&has_moved);
        play(seed, async move |mut library| {
            for gateway in NODES {
                library.upload(gateway).await;
            }
            let script = Rc::clone(&library.script);
            let clock = &script.env.clock;
            let five = &SEVEN[..5];
            let others: Vec<_> = five.iter().copied().filter(|id| *id != victim).collect();
            let gateways: Vec<_> = NODES.into_iter().filter(|id| *id != victim).collect();
            let videos = library.videos.clone();
            let grow = async {
                script.act(Act::Start(first));
                script.act(Act::Start(second));
                let map = script.until("the leader has added both", async || {
                    let leader = script.node(script.leader().await);
                    let map = async |node: &Running| node.metadata().state().cluster_map().clone();
                    leader
                        .ask(map)
                        .await
                        .filter(|map| map.nodes.len() == five.len())
                });
                let map = map.await;
                clock.sleep(after).await;
                let nodes = &script.nodes[..five.len()];
                output.set(all_homes_have(nodes, &map, &library.chunks()).await);
                script.act(Act::Kill(victim));
                library.upload(gateways[0]).await;
                clock.sleep(DOWN + ROUND * 4).await;
                script.until_down(&others, &[victim]).await;
                library
                    .until_all_have_three_copies(&others, EVERY + SOON)
                    .await;
                script.act(Act::Start(victim));
                script.map(five, five.len()).await;
                script.until_down(five, &[]).await;
                library
                    .until_all_have_three_copies(five, EVERY + SOON)
                    .await;
            };
            while_videos_play(seed, &videos, &gateways, grow).await;
            library.play_all(five).await;
        });
        let count = if has_moved.get() { &later } else { &during };
        count.fetch_add(1, Ordering::Relaxed);
    });
    let (during, later) = (during.into_inner(), later.into_inner());
    println!("the node died {during} times during the move, and {later} times after it");
    assert!(during > 0 && later > 0, "{during} {later}");
}
