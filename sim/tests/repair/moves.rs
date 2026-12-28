//! Copies leave the nodes that are no longer homes, while videos play and nodes fail.

use futures_util::future::join_all;
use video_sim::{dice::Dice, runs::on_every_core, trace};

use super::*;

const SIZE: usize = 1_000;
const READERS: u64 = 3;
/// One round fetches the chunks for the new homes, and the next one deletes the old copies.
const TWO_ROUNDS: Duration = Duration::from_secs(70);

/// Every chunk is on its homes on this map, and no upload has used any for long.
pub fn old_chunks(seed: u64, map: &ClusterMap, live: &BTreeMap<ChunkId, Bytes>) -> Setup {
    let mut setup = Setup::new(seed, map.clone());
    setup.put_on_homes(map, live);
    setup.age = UNUSED;
    setup.sweeping.deletion = Deletion::Delete;
    setup
}

impl Script {
    async fn until_only_homes_have(&self, on: &[u64], map: &ClusterMap, limit: Duration) {
        let is_settled = || self.only_homes_have(on, map);
        self.until(limit, "only the homes have the chunks", is_settled)
            .await;
    }

    /// Reads chunk after chunk until the work is done. The readers start with this map and hear of
    /// the newest one only a moment after a node has mentioned it. No read may fail.
    pub async fn while_reading<T>(
        &self,
        seed: u64,
        live: &BTreeMap<ChunkId, Bytes>,
        (first_map, homes): (&ClusterMap, Homes),
        work: impl Future<Output = T>,
    ) -> T {
        let is_done = &Cell::new(false);
        let read = |number: u64| {
            let first_map = first_map.clone();
            async move {
                let env = Env::simulated(!seed.rotate_left(16) ^ number, SimDisk::new());
                let dice = Dice::new(seed.rotate_left(8) ^ number);
                let map = Arc::new(KnownMap::new(env.clone()));
                map.learn(first_map);
                let chunks = ClusterChunks::new(env.clone(), Arc::clone(&map));
                let ids: Vec<_> = live.keys().copied().collect();
                let reading = async {
                    let mut reads = 0;
                    while !is_done.get() {
                        let id = *dice.pick(&ids);
                        let copy = chunks.get(id, homes).await.unwrap();
                        assert!(copy.data == live[&id]);
                        reads += 1;
                        env.clock.sleep(dice.millis(0..100)).await;
                    }
                    reads
                };
                let hearing = async {
                    loop {
                        map.outdated().await;
                        env.clock.sleep(dice.millis(0..500)).await;
                        map.learn(self.node(1).newest_map.borrow().clone());
                    }
                };
                tokio::select! {
                    biased;
                    reads = reading => assert!(reads > 20, "{reads}"),
                    never = hearing => never,
                }
            }
        };
        let work = async {
            let result = work.await;
            is_done.set(true);
            result
        };
        tokio::join!(work, join_all((0..READERS).map(read))).0
    }
}

#[test]
fn chunks_move_to_new_nodes_while_they_are_read() {
    on_every_core(&[1, 2, 3, 4, 5, 6], |&seed| {
        let (before, after) = (map(1, &[1, 2, 3], &[]), map(2, &NODES, &[]));
        let live = chunks(0..60, SIZE);
        old_chunks(seed, &before, &live).play(async move |script| {
            script.leader.says(1, live.keys().copied());
            script.wait(SOON).await;
            script.counts.set(true);
            let moving = async {
                script.tell(&NODES, &after);
                script
                    .until_only_homes_have(&NODES, &after, TWO_ROUNDS)
                    .await;
                script.wait(EVERY).await;
            };
            let start = (&before, Homes::Three);
            script.while_reading(seed, &live, start, moving).await;
            assert!(script.only_homes_have(&NODES, &after));
            assert_eq!(script.fewest.get(), 3);

            // These still look for the chunks where they no longer are.
            let resting = script.wait(SOON);
            script.while_reading(!seed, &live, start, resting).await;
        });
    });
}

/// The map changes after the last answer, when the former home already holds the lock of its copy.
#[test]
fn answers_for_an_old_map_delete_nothing() {
    let (before, (id, data)) = (map(1, &NODES, &[]), chunk(1, SIZE));
    let ranked = rank(id, &before.nodes);
    let [a, b, c, _, former] = ranked[..] else {
        unreachable!()
    };
    let homes = [a, b, c].map(NodeId::get);
    // In the first case the homes stay the same, as when one was away for a moment. In the others
    // the next one has no room for the chunk.
    let runs: Vec<_> = [None, Some(a), Some(b)]
        .into_iter()
        .flat_map(|lost| (1..=5).map(move |seed| (lost, seed)))
        .collect();
    on_every_core(&runs, |&(lost, seed)| {
        let mut setup = Setup::new(seed, before.clone());
        for node in homes.into_iter().chain([former.get()]) {
            setup.put(node, [(id, data.clone())]);
        }
        setup.age = UNUSED;
        setup.sweeping.deletion = Deletion::Delete;
        setup.full = NODES.into();
        setup.play(async move |script| {
            let looked = || script.log.looked.lock().unwrap().len();
            script.hold(c.get());
            script.leader.says(1, [id]);
            script
                .until(SOON, "the homes have looked", || looked() == homes.len())
                .await;

            let lost = lost.map(NodeId::get);
            let up: Vec<_> = NODES.into_iter().filter(|id| Some(*id) != lost).collect();
            let after = map(2, &up, lost.as_slice());
            let former = script.node(former.get());
            let known = Arc::clone(&former.running.borrow().as_ref().unwrap().map);
            let newer = after.clone();
            let learn: Job = Box::new(move || known.learn(newer));
            *former.timer.before_next_look.lock().unwrap() = Some(learn);
            script.release();
            let has_decided = || former.timer.before_next_look.lock().unwrap().is_none();
            script.until(SOON, "it decides", has_decided).await;
            assert!(former.has(id));

            script.tell(&up, &after);
            script.wait(EVERY + SOON).await;
            // It may only go by answers for the newer map.
            assert!(looked() > homes.len());
            assert_eq!(former.has(id), lost.is_some());
        });
    });
}

/// The victim is a new home that has some of its chunks, or a node that others still need.
#[test]
fn a_node_can_die_while_chunks_move_to_two_new_ones() {
    let moments = (0..4).map(|step| Duration::from_millis(step * 20));
    let runs: Vec<_> = moments
        .flat_map(|moment| [1, 3, 4, 5].map(|victim| (moment, victim)))
        .collect();
    let cut_short = AtomicUsize::new(0);
    on_every_core(&runs, |&(moment, victim)| {
        let (before, after) = (map(1, &[1, 2, 3], &[]), map(2, &NODES, &[]));
        let live = chunks(0..60, SIZE);
        let seed = moment.as_millis() as u64 + victim;
        let was_cut = Rc::new(Cell::new(false));
        let output = Rc::clone(&was_cut);
        old_chunks(seed, &before, &live).play(async move |script| {
            script.leader.says(1, live.keys().copied());
            script.wait(SOON).await;
            let others: Vec<_> = NODES.into_iter().filter(|node| *node != victim).collect();
            let moving = async {
                script.tell(&NODES, &after);
                script.wait(moment).await;
                output.set(!script.all_have(&after, &live));
                script.act(Act::Lose(victim, CrashKind::PowerCut));
                script.wait(EVERY + SOON).await;
                let without = map(3, &others, &[victim]);
                script.tell(&others, &without);
                script
                    .until_only_homes_have(&others, &without, TWO_ROUNDS)
                    .await;
                let again = map(4, &NODES, &[]);
                script.tell(&NODES, &again);
                script.act(Act::Start(victim));
                let has_returned = || script.all_have(&again, &live);
                script
                    .until(TWO_ROUNDS, "all homes have the chunks", has_returned)
                    .await;
                // What the victim had counts as just used after the crash, so only the others
                // can have given up their copies by now.
                script
                    .until_only_homes_have(&others, &again, TWO_ROUNDS)
                    .await;
            };
            let start = (&before, Homes::Three);
            script.while_reading(seed, &live, start, moving).await;
        });
        cut_short.fetch_add(usize::from(was_cut.get()), Ordering::Relaxed);
    });
    let cut_short = cut_short.into_inner();
    println!("{cut_short} of {} moves were cut short", runs.len());
    assert!(cut_short > runs.len() / 4 && cut_short < runs.len());
}

/// It starts with the map from its own disk, and may have acted on a newer one before.
#[test]
fn a_node_that_has_not_heard_from_the_leader_deletes_nothing() {
    on_every_core(&[1, 2, 3], |&seed| {
        let (all, (id, data)) = (map(1, &NODES, &[]), chunk(1, SIZE));
        let ranked = rank(id, &all.nodes);
        let former = ranked[3].get();
        let mut setup = old_chunks(seed, &all, &[(id, data.clone())].into());
        setup.put(former, [(id, data)]);
        let short = Duration::from_secs(1);
        setup.sweeping.limits = GarbageLimits::new(short, short, short * 3).unwrap();
        setup.play(async move |script| {
            let node = script.node(former);
            script.act(Act::Kill(former));
            script.wait(POLL).await;
            node.hears_the_leader.set(false);
            script.act(Act::Start(former));
            script
                .until(SOON, "the node is back", || node.has(id))
                .await;
            // It has the list, and all homes would say yes.
            script.leader.says(1, [id]);
            script.wait(EVERY * 3).await;
            assert!(node.has(id));

            node.hears_the_leader.set(true);
            script.tell(&NODES, &all);
            script
                .until_only_homes_have(&NODES, &all, EVERY + SOON)
                .await;
        });
    });
}

#[test]
fn nothing_goes_while_deletion_is_off_and_a_report_only_counts() {
    for (deletion, reports) in [
        (Deletion::Off, None),
        (Deletion::Report, Some("could go")),
        (Deletion::Delete, Some("deleted chunks")),
    ] {
        let live = chunks(0..20, SIZE);
        let (before, after) = (map(1, &[1, 2, 3], &[]), map(2, &NODES, &[]));
        let extra: usize = live
            .keys()
            .map(|id| homes(&after, *id).iter().filter(|home| **home > 3).count())
            .sum();
        let mut setup = old_chunks(1, &before, &live);
        setup.sweeping.deletion = deletion;
        // By default, `video-node` shows only this level and those above it.
        let lines = trace::logged("off,video_storage::moves=info", || {
            setup.play(async move |script| {
                script.leader.says(1, live.keys().copied());
                script.wait(SOON).await;
                script.tell(&NODES, &after);
                let have_moved = || script.all_have(&after, &live);
                script
                    .until(SOON, "all homes have the chunks", have_moved)
                    .await;
                let before = script.questions();
                script.wait(EVERY).await;
                let is_off = deletion == Deletion::Off;
                assert_eq!(script.questions() == before, is_off);
                let is_done = script.only_homes_have(&NODES, &after);
                assert_eq!(is_done, deletion == Deletion::Delete);
            });
        });
        let counts: Vec<usize> = lines
            .iter()
            .filter_map(|line| line.split("chunks=").nth(1))
            .map(|rest| rest.split_whitespace().next().unwrap().parse().unwrap())
            .collect();
        match reports {
            None => assert!(lines.is_empty(), "{lines:#?}"),
            Some(words) => {
                assert!(lines.iter().all(|line| line.contains(words)), "{lines:#?}");
                assert_eq!(counts.iter().sum::<usize>(), extra, "{lines:#?}");
            }
        }
    }
}

/// After a power cut, a chunk that was just deleted can be back. It then counts as just used.
#[test]
fn a_former_home_can_die_while_it_deletes() {
    let runs: Vec<_> = (0..12)
        .flat_map(|calls| [CrashKind::Kill, CrashKind::PowerCut].map(|kind| (calls, kind)))
        .collect();
    on_every_core(&runs, |&(calls, kind)| {
        let all = map(1, &NODES, &[]);
        let live = chunks(0..60, SIZE);
        let mut setup = old_chunks(calls, &all, &live);
        // Node 1 has every chunk, and the homes have theirs as well.
        setup.put(1, live.clone());
        let short = Duration::from_secs(1);
        setup.sweeping.limits = GarbageLimits::new(short, short, short * 3).unwrap();
        setup.play(async move |script| {
            let node = script.node(1);
            let extra = || {
                let extra = live.keys().filter(|id| !homes(&all, **id).contains(&1));
                extra.filter(|id| node.has(**id)).count()
            };
            let before = extra();
            script.leader.says(1, live.keys().copied());
            script
                .until(SOON, "node 1 asks", || script.questions() > 0)
                .await;
            node.disk.break_after(calls, Fault::Stop);
            script
                .until(SOON, "its disk stops", || node.disk.fault_reached())
                .await;
            assert!((1..before).contains(&extra()), "{} of {before}", extra());
            script.act(Act::Lose(1, kind));
            script.wait(SOON).await;
            script.act(Act::Start(1));
            script.wait(SOON).await;
            script
                .until_only_homes_have(&NODES, &all, EVERY + SOON)
                .await;
            for (id, data) in &live {
                let home = homes(&all, *id)[0];
                assert!(script.read(home, *id).await.unwrap() == *data);
            }
        });
    });
}
