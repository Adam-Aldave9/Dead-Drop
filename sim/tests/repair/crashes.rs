//! Nodes die while a chunk is on its way.

use reel_sim::runs::on_every_core;

use super::*;

/// It takes some hundred milliseconds with these delays.
const LARGE: usize = 4_000_000;
const LONG_DELAY: Duration = Duration::from_millis(60);

#[derive(Debug, Clone, Copy)]
enum Death {
    Kill,
    Loss,
    PowerCut,
}

impl Death {
    const ALL: [Self; 3] = [Self::Kill, Self::Loss, Self::PowerCut];

    fn act(self, node: u64) -> Act {
        match self {
            Self::Kill => Act::Kill(node),
            Self::Loss => Act::Lose(node, CrashKind::Kill),
            Self::PowerCut => Act::Lose(node, CrashKind::PowerCut),
        }
    }
}

/// Node 1 lacks a chunk that nodes 2 and 3 have. The one that sends it dies on the way.
#[test]
fn if_the_source_dies_in_the_middle_of_a_chunk_the_next_one_sends_it() {
    let moments = (0..12).map(|step| Duration::from_millis(step * 25));
    let runs: Vec<_> = moments
        .flat_map(|moment| Death::ALL.map(|death| (moment, death)))
        .collect();
    let cut_short = Mutex::new(0);
    on_every_core(&runs, |&(moment, death)| {
        let (map, (id, data)) = (map(1, &[1, 2, 3], &[]), chunk(1, LARGE));
        let mut setup = Setup::new(moment.as_millis() as u64, map);
        setup.longest_delay = LONG_DELAY;
        for node in [2, 3] {
            setup.put(node, [(id, data.clone())]);
        }
        let was_cut = Rc::new(Cell::new(false));
        let output = Rc::clone(&was_cut);
        setup.play(async move |script| {
            script.leader.says(1, [id]);
            let sender = || script.reads().first().map(|(node, _)| *node);
            script
                .until(EVERY + SOON, "a node sends the chunk", || {
                    sender().is_some()
                })
                .await;
            let sender = sender().unwrap();
            script.wait(moment).await;
            output.set(!script.node(1).has(id));
            script.act(death.act(sender));
            script
                .until(SOON, "node 1 has the chunk", || script.node(1).has(id))
                .await;
            assert!(script.read(1, id).await.unwrap() == data);
        });
        *cut_short.lock().unwrap() += usize::from(was_cut.get());
    });
    let cut_short = cut_short.into_inner().unwrap();
    println!("{cut_short} of {} chunks were cut short", runs.len());
    assert!(cut_short > runs.len() / 3, "{cut_short}");
}

#[test]
fn if_the_only_source_dies_the_chunk_comes_once_it_is_back() {
    on_every_core(&Death::ALL, |&death| {
        let (map, (id, data)) = (map(1, &[1, 2, 3], &[]), chunk(1, LARGE));
        let mut setup = Setup::new(1, map);
        setup.longest_delay = LONG_DELAY;
        setup.put(2, [(id, data.clone())]);
        setup.play(async move |script| {
            script.leader.says(1, [id]);
            let is_sending = || !script.reads_from(2).is_empty();
            script
                .until(EVERY + SOON, "node 2 sends the chunk", is_sending)
                .await;
            script.wait(Duration::from_millis(50)).await;
            script.act(death.act(2));
            script.wait(EVERY).await;
            assert!(!script.node(1).has(id));
            script.act(Act::Start(2));
            let all_there = || script.node(1).has(id) && script.node(3).has(id);
            script
                .until(EVERY * 2, "nodes 1 and 3 have the chunk", all_there)
                .await;
            assert!(script.read(1, id).await.unwrap() == data);
        });
    });
}

/// Node 1 dies at every call of its disk, such as between the rename and the sync of the folder.
/// What it said that it has must still be there after a power cut.
#[test]
fn a_node_that_dies_while_it_stores_a_chunk_ends_up_with_a_whole_one() {
    /// More than it makes for these chunks.
    const MOST_CALLS: u64 = 60;
    let runs: Vec<_> = (0..MOST_CALLS)
        .flat_map(|calls| [CrashKind::Kill, CrashKind::PowerCut].map(|kind| (calls, kind)))
        .collect();
    let last_death = Mutex::new(0);
    on_every_core(&runs, |&(calls, kind)| {
        let (map, live) = (map(1, &[1, 2, 3], &[]), chunks(0..3, 3_000));
        let mut setup = Setup::new(calls, map);
        for node in [2, 3] {
            setup.put(node, live.clone());
        }
        let died = Rc::new(Cell::new(false));
        let output = Rc::clone(&died);
        setup.play(async move |script| {
            let node = script.node(1);
            let has_all = || live.keys().all(|id| node.has(*id));
            node.disk.break_after(calls, Fault::Stop);
            script.leader.says(1, live.keys().copied());
            let is_over = || node.disk.fault_reached() || has_all();
            script
                .until(EVERY + SOON, "the node dies or has all chunks", is_over)
                .await;
            output.set(node.disk.fault_reached());
            let counted: BTreeSet<_> = live.keys().filter(|id| node.has(**id)).copied().collect();

            script.act(Act::Lose(1, kind));
            script.wait(POLL).await;
            // This start has to live on what is on the disk.
            script.leader.vanishes();
            script.act(Act::Start(1));
            script
                .until(SOON, "the node is back", || node.running.borrow().is_some())
                .await;
            let intact = node.intact.borrow().clone();
            assert!(intact.is_superset(&counted), "{intact:?} {counted:?}");
            for id in live.keys() {
                assert_eq!(node.has(*id), intact.contains(id), "a torn chunk counts");
            }
            script.leader.says(1, live.keys().copied());
            script
                .until(EVERY + SOON, "node 1 has all chunks", has_all)
                .await;
            for (id, data) in &live {
                assert!(script.read(1, *id).await.unwrap() == data);
            }
        });
        if died.get() {
            let mut last_death = last_death.lock().unwrap();
            *last_death = calls.max(*last_death);
        }
    });
    let last_death = last_death.into_inner().unwrap();
    println!("the latest death came after {last_death} disk calls");
    assert!(
        last_death > 10 && last_death < MOST_CALLS - 1,
        "{last_death}"
    );
}

/// A source can lose its copy without noticing, until somebody reads it.
#[test]
fn a_damaged_copy_is_never_passed_on() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        let (map, (id, data)) = (map(1, &[1, 2, 3], &[]), chunk(1, 3_000));
        let mut setup = Setup::new(seed, map);
        for node in [2, 3] {
            setup.put(node, [(id, data.clone())]);
        }
        setup.play(async move |script| {
            script.node(2).damage.set(Some(id));
            script.wait(POLL * 2).await;
            assert_eq!(script.node(2).damage.get(), None);
            script.leader.says(1, [id]);
            let limit = EVERY + SOON;
            script
                .until(limit, "node 1 has the chunk", || script.node(1).has(id))
                .await;
            assert!(script.read(1, id).await.unwrap() == data);
            // If node 2 was asked, it knows by now, and gets a good copy as well.
            script.wait(EVERY * 2).await;
            if !script.reads_from(2).is_empty() {
                assert!(script.read(2, id).await.unwrap() == data);
            }
        });
    });
}
