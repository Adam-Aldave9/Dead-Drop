//! What a node deletes, and that it keeps whatever an upload may rely on.

use futures_util::future::join_all;
use video_sim::runs::on_every_core;

use super::*;

const SIZE: usize = 1_000;
const HOUR: Duration = Duration::from_hours(1);
const MINUTE: Duration = Duration::from_mins(1);
/// A sweep looks at 256 folders, so it takes about half a second.
const BUSY: Duration = Duration::from_millis(4);
const VERY_BUSY: Duration = Duration::from_millis(40);

/// Every node has all of these chunks, and no video uses them. The nodes have no list yet, so they
/// ask for one every second.
fn setup(seed: u64, dead: &BTreeMap<ChunkId, Bytes>, sweeping: Sweeping) -> Setup {
    let mut setup = Setup::new(seed, map(1, &[1, 2, 3], &[]));
    setup.sweeping = Sweeping {
        deletion: Deletion::Delete,
        ..sweeping
    };
    for node in [1, 2, 3] {
        setup.put(node, dead.clone());
    }
    setup
}

impl Script {
    fn pass_time(&self, time: Duration) {
        for node in &self.nodes {
            node.pass_time(time);
        }
    }

    /// Those of the chunks that the node has.
    fn stored(&self, node: u64, chunks: &BTreeMap<ChunkId, Bytes>) -> BTreeSet<ChunkId> {
        let ids = chunks.keys().copied();
        ids.filter(|id| self.node(node).has(*id)).collect()
    }

    async fn until_stored(&self, chunks: &BTreeMap<ChunkId, Bytes>, count: usize) {
        let limit = EVERY + SOON;
        let goal = format!("{count} chunks are left");
        let is_there = || self.stored(1, chunks).len() == count;
        self.until(limit, &goal, is_there).await;
    }
}

#[derive(Debug, Clone, Copy)]
enum Use {
    Confirm,
    Put,
}

/// Returns how many chunks were gone although node 1 had said that it has them.
fn use_while_sweeping(moment: Duration, how: Use, mistake: Option<Mistake>) -> usize {
    let dead = chunks(0..40, SIZE);
    let sweeping = Sweeping {
        mistake,
        longest_wait: BUSY,
        ..Sweeping::default()
    };
    let broken = Rc::new(Cell::new(0));
    let output = Rc::clone(&broken);
    setup(1, &dead, sweeping).play(async move |script| {
        script.pass_time(HOUR * 24);
        script.leader.says(1, []);
        script.until_stored(&dead, dead.len() - 1).await;
        script.wait(moment).await;
        let node = script.remote(1);
        let mut promised = match how {
            Use::Confirm => {
                let sizes = node.confirm(dead.keys().copied().collect()).await.unwrap();
                let sizes = dead.keys().zip(sizes);
                let stored = sizes.filter(|(_, size)| size.is_some());
                stored.map(|(id, _)| *id).collect::<BTreeSet<_>>()
            }
            Use::Put => {
                let used = dead.iter().step_by(4);
                join_all(used.map(async |(id, data)| {
                    node.put(*id, data.clone()).await.unwrap();
                    *id
                }))
                .await
                .into_iter()
                .collect()
            }
        };
        script.wait(EVERY + SOON).await;
        let left = script.stored(1, &dead);
        assert!(left.is_subset(&promised), "a dead chunk is left");
        promised.retain(|id| !left.contains(id));
        output.set(promised.len());
    });
    broken.get()
}

/// An upload counts on it from the moment of the answer.
#[test]
fn a_node_keeps_every_chunk_that_an_upload_uses_during_a_sweep() {
    let moments = (0..30).map(|step| Duration::from_millis(step * 20));
    let runs: Vec<_> = moments
        .flat_map(|moment| [Use::Confirm, Use::Put].map(|how| (moment, how)))
        .collect();
    let broken_with = |mistake| {
        let broken = AtomicUsize::new(0);
        on_every_core(&runs, |&(moment, how)| {
            let gone = use_while_sweeping(moment, how, mistake);
            broken.fetch_add(gone, Ordering::Relaxed);
        });
        let broken = broken.into_inner();
        println!("{mistake:?} broke {broken} promises in {} runs", runs.len());
        broken
    };
    assert_eq!(broken_with(None), 0);
    for mistake in [Mistake::SweepAnyAge, Mistake::SweepAfterOneLook] {
        assert!(
            broken_with(Some(mistake)) > 0,
            "nothing noticed {mistake:?}"
        );
    }
}

/// Its chunks were unused for 23.5 hours when it last got a list, and for more than 24 later.
#[test]
fn without_a_leader_a_node_sweeps_only_until_its_list_is_an_hour_old() {
    for (passed, mistake, is_swept) in [
        (MINUTE * 45, None, true),
        (MINUTE * 61, None, false),
        (HOUR * 72, None, false),
        (HOUR * 72, Some(Mistake::SweepWithOldList), true),
    ] {
        let dead = chunks(0..10, SIZE);
        let sweeping = Sweeping {
            mistake,
            ..Sweeping::default()
        };
        setup(1, &dead, sweeping).play(async move |script| {
            script.pass_time(MINUTE * 30 + HOUR * 23);
            script.leader.says(1, []);
            script.wait(SOON).await;
            script.leader.vanishes();
            script.pass_time(passed);
            script.wait(EVERY * 3).await;
            let left = if is_swept { 0 } else { dead.len() };
            assert_eq!(
                script.stored(1, &dead).len(),
                left,
                "{passed:?} {mistake:?}"
            );
            // That nothing has changed is as good as a new list.
            script.leader.says(1, []);
            script.until_stored(&dead, 0).await;
        });
    }
}

/// Another upload has used the same bytes in the meantime, on other nodes. If this one says that it
/// has them after it has heard of the new map, it must keep them.
#[test]
fn a_new_map_ends_a_sweep_and_what_is_left_goes_by_a_new_list() {
    let moments: Vec<_> = (0..20)
        .map(|step| Duration::from_millis(step * 200))
        .collect();
    let left_over = AtomicUsize::new(0);
    on_every_core(&moments, |&moment| {
        // So many that often one of them waits for a thread when the map changes.
        let dead = chunks(0..200, SIZE);
        let sweeping = Sweeping {
            longest_wait: VERY_BUSY,
            ..Sweeping::default()
        };
        let output = Rc::new(Cell::new(0));
        let left = Rc::clone(&output);
        setup(1, &dead, sweeping).play(async move |script| {
            script.pass_time(HOUR * 24);
            script.leader.says(1, []);
            script.until_stored(&dead, dead.len() - 1).await;
            script.wait(moment).await;
            let used = script.stored(1, &dead);
            script.leader.says(2, used.iter().copied());
            script.tell(&NODES, &map(2, &[1, 2, 3], &[]));
            // Repair would soon bring back what is gone.
            for _ in 0..500 {
                script.wait(Duration::from_millis(1)).await;
                assert_eq!(script.stored(1, &dead), used);
            }
            script.wait(EVERY * 2).await;
            assert_eq!(script.stored(1, &dead), used);
            left.set(used.len());
        });
        left_over.fetch_add(output.get(), Ordering::Relaxed);
    });
    let left_over = left_over.into_inner();
    println!("{left_over} chunks were left in {} runs", moments.len());
    assert!(left_over > moments.len() * 5, "{left_over}");
}

#[derive(Debug, Clone, Copy)]
enum Meanwhile {
    NewMap,
    AnHour,
}

/// The leader builds the list, then a video uses the chunks, and only then the list arrives.
/// `is_first` says whether it is the first list of the node, or the answer that nothing has changed.
#[test]
fn a_list_that_was_on_its_way_for_too_long_sweeps_nothing() {
    let runs: Vec<_> = [true, false]
        .into_iter()
        .flat_map(|is_first| [Meanwhile::NewMap, Meanwhile::AnHour].map(|what| (is_first, what)))
        .flat_map(|(is_first, what)| (0..12).map(move |step| (is_first, what, step)))
        .collect();
    on_every_core(&runs, |&(is_first, what, step)| {
        let dead = chunks(0..10, SIZE);
        setup(1, &dead, Sweeping::default()).play(async move |script| {
            if !is_first {
                script.leader.says(1, []);
                script.wait(SOON).await;
            }
            script.pass_time(HOUR * 24);
            script.leader.takes(Duration::from_secs(8));
            script.leader.says(1, []);
            let until_asked = if is_first {
                Duration::ZERO
            } else {
                EVERY - SOON
            };
            script.wait(until_asked + MINUTE / 120 * step).await;
            script.leader.says(2, dead.keys().copied());
            match what {
                Meanwhile::NewMap => script.tell(&NODES, &map(2, &[1, 2, 3], &[])),
                Meanwhile::AnHour => script.pass_time(HOUR),
            }
            script.wait(EVERY * 2).await;
            assert_eq!(script.stored(1, &dead).len(), dead.len());
        });
    });
}

/// The threads are so busy that it takes about 50 seconds to look at all 256 folders.
#[test]
fn a_long_sweep_does_not_hold_up_repair_and_reaches_every_folder() {
    let (dead, live) = (chunks(0..20, SIZE), chunks(100..105, SIZE));
    let sweeping = Sweeping {
        longest_wait: Duration::from_millis(400),
        ..Sweeping::default()
    };
    setup(1, &dead, sweeping).play(async move |script| {
        script.pass_time(HOUR * 24);
        script.leader.says(1, []);
        script.until_stored(&dead, dead.len() - 1).await;
        let node = script.remote(2);
        for (id, data) in &live {
            node.put(*id, data.clone()).await.unwrap();
        }
        script.leader.says(2, live.keys().copied());
        let is_repaired = || script.stored(1, &live).len() == live.len();
        script
            .until(EVERY + SOON, "node 1 has the live chunks", is_repaired)
            .await;
        let is_gone = || script.stored(1, &dead).is_empty();
        script
            .until(EVERY * 8, "no dead chunk is left", is_gone)
            .await;
    });
}

/// A node that has just started asks for the list before it knows the newest map.
#[test]
fn a_node_that_gets_a_new_map_with_its_list_sweeps_at_once() {
    let moments: Vec<_> = (0..16).map(|step| MINUTE / 240 * step).collect();
    on_every_core(&moments, |&moment| {
        let dead = chunks(0..10, SIZE);
        setup(1, &dead, Sweeping::default()).play(async move |script| {
            script.pass_time(HOUR * 24);
            script.leader.takes(Duration::from_secs(1));
            script.leader.says(1, []);
            script.wait(moment).await;
            script.tell(&NODES, &map(2, &[1, 2, 3], &[]));
            let is_gone = || script.stored(1, &dead).is_empty();
            script
                .until(EVERY / 3, "all chunks are gone", is_gone)
                .await;
        });
    });
}

/// With such a slow network, node 1 needs many rounds to fetch what it lacks.
#[test]
fn a_long_repair_does_not_keep_dead_chunks_alive() {
    let (dead, live) = (chunks(0..40, SIZE), chunks(100..1_500, SIZE));
    let mut setup = setup(1, &dead, Sweeping::default());
    setup.longest_delay = Duration::from_secs(1);
    setup.put(2, live.clone());
    setup.play(async move |script| {
        script.pass_time(HOUR * 24);
        script.leader.says(1, live.keys().copied());
        script.until_stored(&dead, 0).await;
        let fetched = script.stored(1, &live).len();
        assert!(fetched > 0 && fetched < live.len() / 2, "{fetched}");
        script.wait(EVERY).await;
        assert!(script.stored(1, &live).len() > fetched);
    });
}

/// Each deletion is one call. Those that were not synced come back after a power cut.
#[test]
fn a_node_that_dies_during_a_sweep_keeps_the_live_chunks_and_sweeps_the_rest_later() {
    const DEAD: u32 = 6;
    let runs: Vec<_> = (0..u64::from(DEAD))
        .flat_map(|calls| [CrashKind::Kill, CrashKind::PowerCut].map(|kind| (calls, kind)))
        .collect();
    on_every_core(&runs, |&(calls, kind)| {
        let (dead, live) = (chunks(0..DEAD, SIZE), chunks(100..106, SIZE));
        let mut setup = setup(calls, &dead, Sweeping::default());
        setup.put(1, live.clone());
        setup.play(async move |script| {
            let node = script.node(1);
            script.pass_time(HOUR * 24);
            node.disk.break_after(calls, Fault::Stop);
            script.leader.says(1, live.keys().copied());
            let died = || node.disk.fault_reached();
            script.until(SOON, "the node dies", died).await;
            script.act(Act::Lose(1, kind));
            script.wait(POLL).await;
            script.act(Act::Start(1));
            let is_back = || node.running.borrow().is_some();
            script.until(SOON, "the node is back", is_back).await;
            assert_eq!(script.stored(1, &live).len(), live.len());
            let back = script.stored(1, &dead);
            let fewest = if kind == CrashKind::Kill {
                dead.len() - calls as usize
            } else {
                dead.len()
            };
            assert_eq!(back.len(), fewest);
            assert!(back.is_subset(&node.intact.borrow()));

            // They all count as just used.
            script.pass_time(HOUR * 23);
            script.wait(EVERY * 2).await;
            assert_eq!(script.stored(1, &dead), back);
            script.pass_time(HOUR);
            script.until_stored(&dead, 0).await;
            assert_eq!(script.stored(1, &live).len(), live.len());
            for (id, data) in &live {
                assert!(script.read(1, *id).await.unwrap() == data);
            }
        });
    });
}

#[test]
fn one_file_that_cannot_be_deleted_does_not_end_the_sweep() {
    let dead = chunks(0..10, SIZE);
    setup(1, &dead, Sweeping::default()).play(async move |script| {
        let node = script.node(1);
        script.pass_time(HOUR * 24);
        node.disk.break_after(4, Fault::FailOnce);
        script.leader.says(1, []);
        script.wait(SOON).await;
        assert!(node.disk.fault_reached());
        // The node cannot tell whether the file is still there, so it no longer counts on it.
        assert_eq!(script.stored(1, &dead), BTreeSet::new());
        script.act(Act::Kill(1));
        script.wait(POLL).await;
        script.act(Act::Start(1));
        let is_back = || node.running.borrow().is_some();
        script.until(SOON, "the node is back", is_back).await;
        assert_eq!(script.stored(1, &dead).len(), 1);
        script.pass_time(HOUR * 24);
        script.until_stored(&dead, 0).await;
    });
}
