//! Videos are uploaded while some nodes are gone, so others store chunks in their place.

use std::{rc::Rc, time::Duration};

use reel_rpc::{KnownMap, RemoteChunks};
use reel_sim::runs::on_every_core;
use reel_types::{ChunkId, Chunks, NodeId, StoreError};

use crate::{
    lost_nodes::{DOWN, ROUND, SUSPECT},
    membership::Act,
    nodes::{FIVE, NODES, address},
    repair::{EVERY, SOON, play},
};

/// The metadata needs two of the first three nodes.
const PAIRS: [[NodeId; 2]; 7] = [
    [FIVE[3], FIVE[4]],
    [FIVE[0], FIVE[3]],
    [FIVE[1], FIVE[3]],
    [FIVE[2], FIVE[3]],
    [FIVE[0], FIVE[4]],
    [FIVE[1], FIVE[4]],
    [FIVE[2], FIVE[4]],
];
/// The leader may be gone, and the clients try again until there is another one.
const TIME_TO_UPLOAD: Duration = Duration::from_secs(20);
/// With a leader, and once the nodes that are gone are known.
const AT_ONCE: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy)]
enum Gone {
    Killed,
    Frozen,
}

/// How long the nodes have been gone when the uploads start.
#[derive(Debug, Clone, Copy)]
enum Since {
    Now,
    Suspected,
    Down,
}

#[test]
fn uploads_complete_while_two_of_five_nodes_are_gone() {
    let mut runs = Vec::new();
    for pair in PAIRS {
        for gone in [Gone::Killed, Gone::Frozen] {
            for since in [Since::Now, Since::Suspected, Since::Down] {
                runs.push((pair, gone, since));
            }
        }
    }
    on_every_core(&runs, |&(pair, gone, since)| {
        play(1, async move |mut library| {
            let script = Rc::clone(&library.script);
            let clock = &script.env.clock;
            let others: Vec<_> = FIVE.into_iter().filter(|id| !pair.contains(id)).collect();
            library.upload(others[0]).await;
            for node in pair {
                script.act(match gone {
                    Gone::Killed => Act::Kill(node),
                    Gone::Frozen => Act::Freeze(node),
                });
            }
            match since {
                Since::Now => {}
                // Time enough for a new leader, too.
                Since::Suspected => clock.sleep(SUSPECT + ROUND * 4).await,
                Since::Down => {
                    clock.sleep(DOWN).await;
                    script.until_down(&others, &pair).await;
                }
            }
            for gateway in &others {
                let start = clock.instant();
                library.upload(*gateway).await;
                let took = clock.instant() - start;
                let limit = match since {
                    Since::Now => TIME_TO_UPLOAD,
                    Since::Suspected | Since::Down => AT_ONCE,
                };
                assert!(took < limit, "{pair:?} {gone:?} {since:?}: {took:?}");
            }
            script.until_down(&others, &pair).await;
            let limit = match gone {
                Gone::Killed => SOON,
                // Repair also asks the nodes that are Down, and waits for them.
                Gone::Frozen => EVERY,
            };
            library.until_all_have_three_copies(&others, limit).await;
            library.play_all(&others).await;

            for node in pair {
                script.act(match gone {
                    Gone::Killed => Act::Start(node),
                    Gone::Frozen => Act::Thaw(node),
                });
            }
            script.until_down(&FIVE, &[]).await;
            library
                .until_all_have_three_copies(&FIVE, EVERY + SOON)
                .await;
            library.play_all(&FIVE).await;
        });
    });
}

/// The homes then have to get the chunk from the only other node with a copy, or two.
#[test]
fn a_stand_in_can_die_before_the_homes_have_the_chunk() {
    on_every_core(&NODES, |&stand_in| {
        play(stand_in.get(), async move |mut library| {
            let script = Rc::clone(&library.script);
            let pair = [FIVE[3], FIVE[4]];
            for node in pair {
                script.act(Act::Kill(node));
            }
            for gateway in NODES {
                library.upload(gateway).await;
            }
            script.act(Act::Kill(stand_in));
            for node in pair {
                script.act(Act::Start(node));
            }
            let others: Vec<_> = FIVE.into_iter().filter(|node| *node != stand_in).collect();
            library.play_all(&others[..1]).await;
            script.until_down(&others, &[stand_in]).await;
            library
                .until_all_have_three_copies(&others, EVERY + SOON)
                .await;
            library.play_all(&others).await;
            script.act(Act::Start(stand_in));
            script.until_down(&FIVE, &[]).await;
            library
                .until_all_have_three_copies(&FIVE, EVERY + SOON)
                .await;
        });
    });
}

/// It has its map from its own disk, but may have acted on a newer one before.
#[test]
fn a_node_that_restarts_without_a_leader_serves_reads_and_accepts_nothing() {
    on_every_core(&NODES, |&alone| {
        play(alone.get(), async move |mut library| {
            let script = Rc::clone(&library.script);
            for gateway in FIVE {
                library.upload(gateway).await;
            }
            library
                .until_all_have_three_copies(&FIVE, EVERY + SOON)
                .await;
            for node in FIVE {
                script.act(Act::Kill(node));
            }
            script.env.clock.sleep(SOON).await;
            script.act(Act::Start(alone));
            script.env.clock.sleep(SOON).await;

            let map = script.known_map(alone).await;
            assert_eq!(map.nodes.len(), FIVE.len());
            let epoch = map.epoch;
            let known = KnownMap::new(script.env.clone());
            known.learn(map);
            let node = RemoteChunks::new(script.env.clone(), &address(alone), known.into());
            let node = node.unwrap();
            let here = library.chunks().into_iter().collect::<Vec<_>>();
            let mut found = 0;
            for id in &here {
                match node.get(*id).await {
                    Ok(_) => found += 1,
                    Err(StoreError::NotFound(_)) => {}
                    Err(error) => panic!("{error:?}"),
                }
            }
            assert!(found > here.len() / 3, "{found}");
            let new = b"new".as_slice();
            let refused = node.put(ChunkId::of(new), new.into()).await;
            assert!(
                matches!(refused, Err(StoreError::Unavailable(_))),
                "{refused:?}"
            );
            let refused = node.confirm(here).await;
            assert!(
                matches!(refused, Err(StoreError::Unavailable(_))),
                "{refused:?}"
            );

            for node in FIVE.into_iter().filter(|node| *node != alone) {
                script.act(Act::Start(node));
            }
            script
                .until("the node accepts chunks again", async || {
                    let stored = node.put(ChunkId::of(new), new.into()).await;
                    stored.ok()
                })
                .await;
            assert!(script.known_map(alone).await.epoch >= epoch);
        });
    });
}
