//! A disk damages copies, and the cluster replaces them although nobody plays the video.

use video_sim::runs::on_every_core;

use super::*;

const SIZE: usize = 1_000;
const PERIOD: Duration = Duration::from_secs(20);
/// By then the damage is found, and the next round has fetched a good copy.
const LIMIT: Duration = Duration::from_secs(70);

/// The homes of a chunk, and the nodes that are not.
fn split(map: &ClusterMap, id: ChunkId) -> (Vec<u64>, Vec<u64>) {
    let homes = homes(map, id);
    let others = NODES.into_iter().filter(|node| !homes.contains(node));
    (homes.clone(), others.collect())
}

async fn until_replaced(script: &Script, id: ChunkId, nodes: &[u64]) {
    let was_found = |node: &u64| !script.node(*node).has(id);
    let waiting = RefCell::new(nodes.to_vec());
    let all_were_found = || {
        waiting.borrow_mut().retain(|node| !was_found(node));
        waiting.borrow().is_empty()
    };
    script
        .until(LIMIT, "the damage is found", all_were_found)
        .await;
    let all_have_it = || nodes.iter().all(|node| script.node(*node).has(id));
    script
        .until(LIMIT, "the copies are replaced", all_have_it)
        .await;
}

#[test]
fn damaged_copies_are_replaced_without_anyone_reading_the_video() {
    let runs: Vec<_> = (1..=2)
        .flat_map(|damaged| (0..12).map(move |seed| (damaged, seed)))
        .collect();
    on_every_core(&runs, |&(damaged, seed)| {
        let (map, live) = (map(1, &NODES, &[]), chunks(0..20, SIZE));
        let mut setup = Setup::new(seed, map.clone());
        setup.check_period = PERIOD;
        setup.put_on_homes(&map, &live);
        setup.play(async move |script| {
            script.leader.says(1, live.keys().copied());
            script.wait(EVERY).await;
            let id = *live.keys().nth(seed as usize).unwrap();
            let (homes, _) = split(&map, id);
            let (broken, good) = homes.split_at(damaged);
            script.damage(id, broken).await;
            assert_eq!(script.whole_copies(id, &homes).await, good);
            assert_eq!(script.reads(), []);

            until_replaced(&script, id, broken).await;
            assert_eq!(script.whole_copies(id, &homes).await, homes);
            for node in broken {
                assert!(script.node(*node).bad.borrow().contains(&id));
            }
            // Only repair has read anything, and only this chunk.
            let reads = script.reads();
            assert!(reads.iter().all(|(_, read)| *read == id), "{reads:?}");
            // The other damaged copy may be asked first, and is then found out.
            let is_good = |(node, _): &(u64, ChunkId)| good.contains(node);
            assert!(reads.iter().any(is_good), "{reads:?}");
            assert!(damaged > 1 || reads.iter().all(is_good), "{reads:?}");

            script.wait(PERIOD * 2).await;
            assert!(script.all_have(&map, &live));
            assert_eq!(script.reads(), reads);
        });
    });
}

/// It is a loss that the cluster can only report, until a node returns that still has the chunk.
#[test]
fn a_chunk_without_any_good_copy_is_reported_until_one_returns() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        let (map, live) = (map(1, &NODES, &[]), chunks(0..20, SIZE));
        let id = *live.keys().nth(seed as usize).unwrap();
        let (homes, others) = split(&map, id);
        let mut setup = Setup::new(seed, map.clone());
        setup.check_period = PERIOD;
        setup.put_on_homes(&map, &live);
        setup.put(others[0], [(id, live[&id].clone())]);
        setup.play(async move |script| {
            script.leader.says(1, live.keys().copied());
            script.act(Act::Kill(others[0]));
            script.wait(EVERY).await;
            let nodes = |missing: Missing| {
                let nodes = homes.iter().map(|node| script.node(*node).missing());
                nodes.into_iter().all(|reported| reported == Some(missing))
            };
            let nothing = Missing::default();
            assert!(nodes(nothing));

            script.damage(id, &homes).await;
            let lost = Missing { copies: 1, lost: 1 };
            let is_reported = || nodes(lost);
            script
                .until(LIMIT, "all homes report the loss", is_reported)
                .await;
            script.wait(EVERY * 2).await;
            assert!(is_reported());
            assert!(script.whole_copies(id, &homes).await.is_empty());
            for node in &homes {
                assert!(script.node(*node).bad.borrow().contains(&id));
            }

            script.act(Act::Start(others[0]));
            let is_well = || nodes(nothing);
            script.until(LIMIT, "nothing is missing", is_well).await;
            assert_eq!(script.whole_copies(id, &homes).await, homes);
        });
    });
}

/// It takes some hundred milliseconds with these delays.
const LARGE: usize = 4_000_000;
const LONG_DELAY: Duration = Duration::from_millis(60);

#[derive(Debug, Clone, Copy, PartialEq)]
enum Victim {
    /// The one that node 1 has asked for the chunk.
    Source,
    Both,
    /// The copy that has just arrived.
    New,
}

#[test]
fn a_copy_that_is_damaged_while_it_is_fetched_is_replaced_as_well() {
    let moments = (0..12).map(|step| Duration::from_millis(step * 40));
    let runs: Vec<_> = moments
        .flat_map(|moment| {
            [Victim::Source, Victim::Both, Victim::New].map(|victim| (moment, victim))
        })
        .collect();
    let on_its_way = Mutex::new(0);
    on_every_core(&runs, |&(moment, victim)| {
        let (map, (id, data)) = (map(1, &[1, 2, 3], &[]), chunk(1, LARGE));
        let mut setup = Setup::new(moment.as_millis() as u64, map);
        setup.longest_delay = LONG_DELAY;
        setup.check_period = PERIOD;
        for node in [2, 3] {
            setup.put(node, [(id, data.clone())]);
        }
        let was_early = Rc::new(Cell::new(false));
        let output = Rc::clone(&was_early);
        setup.play(async move |script| {
            script.leader.says(1, [id]);
            let sender = || script.reads().first().map(|(node, _)| *node);
            let is_sending = || sender().is_some();
            script
                .until(EVERY + SOON, "a node sends the chunk", is_sending)
                .await;
            let has_it = || script.node(1).has(id);
            if victim == Victim::New {
                script.until(SOON, "node 1 has the chunk", has_it).await;
            }
            script.wait(moment).await;
            output.set(!has_it());
            let broken = match victim {
                Victim::Source => vec![sender().unwrap()],
                Victim::Both => vec![2, 3],
                Victim::New => vec![1],
            };
            script.damage(id, &broken).await;

            until_replaced(&script, id, &broken).await;
            script.until(LIMIT, "node 1 has the chunk", has_it).await;
            assert_eq!(script.whole_copies(id, &[1, 2, 3]).await, [1, 2, 3]);
        });
        *on_its_way.lock().unwrap() += usize::from(was_early.get());
    });
    let on_its_way = on_its_way.into_inner().unwrap();
    println!("{on_its_way} chunks were on their way");
    assert!(on_its_way > runs.len() / 4, "{on_its_way}");
}

/// The source is asked for a chunk that it claims to have, and finds the damage only then.
#[test]
fn a_source_that_finds_the_damage_itself_gets_a_good_copy_too() {
    on_every_core(&[1, 2, 3, 4, 5, 6], |&seed| {
        let (map, live) = (map(1, &[1, 2, 3], &[]), chunks(0..12, SIZE));
        let mut setup = Setup::new(seed, map.clone());
        for node in [2, 3] {
            setup.put(node, live.clone());
        }
        setup.play(async move |script| {
            for id in live.keys() {
                script.damage(*id, &[2]).await;
            }
            script.leader.says(1, live.keys().copied());
            let all_there = || script.all_have(&map, &live);
            script
                .until(EVERY + SOON, "node 1 has all chunks", all_there)
                .await;
            script.wait(EVERY * 2).await;
            assert!(all_there());
            let asked = script.reads_from(2);
            assert!(!asked.is_empty());
            for id in live.keys() {
                assert!(script.whole_copies(*id, &[1, 3]).await == [1, 3]);
                // Without a disk check, it knows only of those that somebody asked for.
                let was_replaced = script.whole_copies(*id, &[2]).await == [2];
                assert_eq!(was_replaced, asked.contains(id));
            }
        });
    });
}

/// Node 1 dies at every call of its disk, from the first look at the damaged file until the good
/// copy is in its place.
#[test]
fn a_node_that_dies_while_it_moves_a_damaged_file_still_replaces_it() {
    /// More than it makes until then.
    const MOST_CALLS: u64 = 80;
    let runs: Vec<_> = (0..MOST_CALLS)
        .flat_map(|calls| [CrashKind::Kill, CrashKind::PowerCut].map(|kind| (calls, kind)))
        .collect();
    let deaths = Mutex::new(BTreeMap::<_, usize>::new());
    on_every_core(&runs, |&(calls, kind)| {
        let (map, live) = (map(1, &[1, 2, 3], &[]), chunks(0..3, 3_000));
        let mut setup = Setup::new(calls, map);
        setup.check_period = EVERY;
        for node in [1, 2, 3] {
            setup.put(node, live.clone());
        }
        let moment = Rc::new(Cell::new(None));
        let output = Rc::clone(&moment);
        setup.play(async move |script| {
            let node = script.node(1);
            script.leader.says(1, live.keys().copied());
            let id = *live.keys().next().unwrap();
            script.damage(id, &[1]).await;
            node.disk.break_after(calls, Fault::Stop);
            let was_found = Cell::new(false);
            let is_over = || {
                was_found.set(was_found.get() || !node.has(id));
                node.disk.fault_reached() || was_found.get() && node.has(id)
            };
            script
                .until(LIMIT * 2, "the node dies or has a good copy", is_over)
                .await;
            if node.disk.fault_reached() {
                output.set(Some(was_found.get()));
            }

            script.act(Act::Lose(1, kind));
            script.wait(POLL).await;
            script.act(Act::Start(1));
            script
                .until(SOON, "the node is back", || node.running.borrow().is_some())
                .await;
            // The damaged file is in one of the two folders, or a good one has taken its place.
            let is_moved = node.bad.borrow().contains(&id);
            let is_whole = node.intact.borrow().contains(&id);
            assert!(is_moved || !is_whole, "nobody has kept the damaged file");
            assert_eq!(
                node.intact.borrow().len(),
                live.len() - 1 + usize::from(is_whole)
            );

            // It needs one pass to find the file again, and one round to replace it.
            script.wait(LIMIT).await;
            for id in live.keys() {
                assert!(node.has(*id));
                assert_eq!(script.whole_copies(*id, &[1, 2, 3]).await, [1, 2, 3]);
            }
            assert!(node.bad.borrow().contains(&id));
        });
        *deaths.lock().unwrap().entry(moment.get()).or_default() += 1;
    });
    let deaths = deaths.into_inner().unwrap();
    println!("deaths before and after the node knew of the damage: {deaths:?}");
    for moment in [None, Some(false), Some(true)] {
        assert!(deaths.get(&moment) > Some(&4), "{deaths:?}");
    }
}
