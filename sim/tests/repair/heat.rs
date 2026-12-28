//! The chunks of hot videos get two more copies and lose them again, while nodes fail or go by an
//! old list.

use video_sim::{dice::Dice, runs::on_every_core};
use video_types::VideoId;

use super::{moves::old_chunks, *};

const SIZE: usize = 1_000;
const TWO_ROUNDS: Duration = Duration::from_secs(70);
const VIDEO: VideoId = VideoId::from_bytes([1; 16]);

/// The hot videos and their chunks.
type Hot = BTreeMap<VideoId, BTreeSet<ChunkId>>;

fn all_of(hot: &Hot) -> BTreeSet<ChunkId> {
    hot.values().flatten().copied().collect()
}

/// The first of these chunks are those of the video.
fn first(live: &BTreeMap<ChunkId, Bytes>, count: usize) -> Hot {
    [(VIDEO, live.keys().copied().take(count).collect())].into()
}

impl Script {
    /// The leader has these lists from now on. All nodes hear of them but those that are cut off.
    fn set_heat(
        &self,
        version: u64,
        live: &BTreeMap<ChunkId, Bytes>,
        hot: &Hot,
        cut_off: &BTreeSet<u64>,
    ) {
        let version = LogPosition::new(version);
        let chunks = hot
            .iter()
            .map(|(id, chunks)| (*id, chunks.iter().copied().collect()));
        let list = LiveList::new(version, live.keys().copied().collect());
        *self.leader.list.lock().unwrap() = Some(list.with_hot(chunks.collect()));
        self.leader.cut_off.lock().unwrap().clone_from(cut_off);
        for node in self
            .nodes
            .iter()
            .filter(|node| !cut_off.contains(&node.number))
        {
            node.hot_list.replace(HotList {
                version,
                videos: hot.keys().copied().collect(),
            });
            if let Some(running) = &*node.running.borrow() {
                node.tell(&running.map);
            }
        }
    }

    /// What this node says that it lacks of the video, once it has looked.
    fn missing_extra(&self, node: u64, video: VideoId) -> Option<u64> {
        let node = self.node(node).running.borrow();
        let counters = node.as_ref()?.store.counters();
        counters.missing_extra.get(&video).copied()
    }

    fn copies(&self) -> usize {
        let nodes = self.nodes.iter();
        nodes
            .map(|node| self.chunks.iter().filter(|id| node.has(**id)).count())
            .sum()
    }
}

#[test]
fn a_hot_video_has_two_more_copies_until_it_cools() {
    on_every_core(&[1, 2, 3, 4, 5, 6], |&seed| {
        let (map, live) = (map(1, &NODES, &[]), chunks(0..30, SIZE));
        let hot = first(&live, 20);
        old_chunks(seed, &map, &live).play(async move |script| {
            let everyone = BTreeSet::new();
            script.set_heat(1, &live, &Hot::new(), &everyone);
            script.wait(SOON).await;
            script.counts.set(true);
            let nothing_is_in_danger = || {
                let mut nodes = script.nodes.iter();
                nodes.all(|node| node.missing() == Some(Missing::default()))
            };
            let heating = async {
                script.set_heat(2, &live, &hot, &everyone);
                let is_complete = || {
                    assert!(nothing_is_in_danger());
                    script.only_homes_have_while_hot(&NODES, &map, &all_of(&hot))
                };
                script
                    .until(SOON, "the video has five copies", is_complete)
                    .await;
                let say_so = || {
                    NODES
                        .iter()
                        .all(|node| script.missing_extra(*node, VIDEO) == Some(0))
                };
                script.until(SOON, "all nodes say so", say_so).await;
                script.wait(EVERY + SOON).await;
                assert!(is_complete());

                script.set_heat(3, &live, &Hot::new(), &everyone);
                let has_three = || {
                    assert!(nothing_is_in_danger());
                    script.only_homes_have(&NODES, &map)
                };
                script.until(SOON, "it has three again", has_three).await;
                script.wait(EVERY + SOON).await;
                assert!(has_three());
                assert_eq!(script.missing_extra(1, VIDEO), None);
            };
            let start = (&map, Homes::Five);
            script.while_reading(seed, &live, start, heating).await;
            assert_eq!(script.fewest.get(), 3);
        });
    });
}

/// Both videos use some of the chunks, as two uploads of the same file do.
#[test]
fn a_node_counts_down_the_extra_copies_of_each_hot_video() {
    const LARGE: usize = 200_000;
    let other = VideoId::from_bytes([2; 16]);
    on_every_core(&NODES, |&number| {
        let (map, live) = (map(1, &NODES, &[]), chunks(0..100, LARGE));
        let ids: Vec<_> = live.keys().copied().collect();
        let hot = Hot::from([
            (VIDEO, ids[..60].iter().copied().collect()),
            (other, ids[40..90].iter().copied().collect()),
        ]);
        old_chunks(number, &map, &live).play(async move |script| {
            script.set_heat(1, &live, &Hot::new(), &BTreeSet::new());
            script.wait(SOON).await;
            script.set_heat(2, &live, &hot, &BTreeSet::new());
            let node = script.node(number);
            let lacks = |video| {
                let chunks = hot[&video].iter();
                chunks.filter(|id| !node.has(**id)).count() as u64
            };
            let last = Cell::new([lacks(VIDEO), lacks(other)]);
            assert!(last.get().iter().all(|count| *count > 2 * FETCHES as u64));
            let counts_down = || {
                let counts = [VIDEO, other].map(|video| script.missing_extra(number, video));
                let [Some(one), Some(two)] = counts else {
                    return false;
                };
                let now = [one, two];
                for ((now, before), video) in now.into_iter().zip(last.get()).zip([VIDEO, other]) {
                    assert!(now <= before);
                    assert!(now - lacks(video) <= FETCHES as u64);
                }
                last.set(now);
                now == [0, 0]
            };
            script
                .until(EVERY + SOON, "nothing is missing", counts_down)
                .await;
            assert_eq!(node.missing(), Some(Missing::default()));
        });
    });
}

/// Each node is one of the first three homes of some chunks, and an extra home of others.
#[test]
fn a_node_can_die_while_a_video_turns_hot_or_cools() {
    let moments = (0..5).map(|step| Duration::from_millis(step * 15));
    let runs: Vec<_> = moments
        .flat_map(|moment| [1, 3, 5].map(|victim| (moment, victim)))
        .collect();
    let cut_short = AtomicUsize::new(0);
    on_every_core(&runs, |&(moment, victim)| {
        let (all, live) = (map(1, &NODES, &[]), chunks(0..30, SIZE));
        let hot = first(&live, 20);
        let seed = moment.as_millis() as u64 + victim;
        let was_cut = Rc::new(Cell::new(false));
        let output = Rc::clone(&was_cut);
        old_chunks(seed, &all, &live).play(async move |script| {
            let everyone = BTreeSet::new();
            script.set_heat(1, &live, &Hot::new(), &everyone);
            script.wait(SOON).await;
            script.counts.set(true);
            let others: Vec<_> = NODES.into_iter().filter(|node| *node != victim).collect();
            let without = map(2, &others, &[victim]);
            let again = map(3, &NODES, &[]);
            let streamed = all_of(&hot);
            let heating = async {
                script.set_heat(2, &live, &hot, &everyone);
                script.wait(moment).await;
                let is_complete = script.only_homes_have_while_hot(&NODES, &all, &streamed);
                output.set(!is_complete);
                script.act(Act::Lose(victim, CrashKind::PowerCut));
                script.wait(SOON).await;
                script.tell(&others, &without);
                let has_four = || script.only_homes_have_while_hot(&others, &without, &streamed);
                script
                    .until(TWO_ROUNDS, "every other node has the video", has_four)
                    .await;

                script.set_heat(3, &live, &Hot::new(), &everyone);
                script.wait(moment).await;
                script.act(Act::Start(victim));
                script.tell(&NODES, &again);
                // What the victim had counts as just used after the crash, so only the others can
                // have given up their copies by now.
                let has_three =
                    || script.all_have(&again, &live) && script.only_homes_have(&others, &again);
                script
                    .until(TWO_ROUNDS, "it has three copies", has_three)
                    .await;

                script.set_heat(4, &live, &hot, &everyone);
                script.wait(moment).await;
                script.act(Act::Kill(victim));
                script.wait(POLL).await;
                script.act(Act::Start(victim));
                let has_five = || script.only_homes_have_while_hot(&NODES, &again, &streamed);
                script.node(victim).pass_time(UNUSED);
                script
                    .until(TWO_ROUNDS, "it has five copies", has_five)
                    .await;

                script.set_heat(5, &live, &Hot::new(), &everyone);
                script.wait(moment / 3).await;
                script.act(Act::Lose(victim, CrashKind::PowerCut));
                script.wait(SOON).await;
                script.act(Act::Start(victim));
                script.wait(SOON).await;
                script.node(victim).pass_time(UNUSED);
                let has_three = || script.only_homes_have(&NODES, &again);
                script
                    .until(TWO_ROUNDS, "it has three copies again", has_three)
                    .await;
            };
            script
                .while_reading(seed, &live, (&all, Homes::Five), heating)
                .await;
            // One was on the victim.
            assert!(script.fewest.get() >= 2);
        });
        cut_short.fetch_add(usize::from(was_cut.get()), Ordering::Relaxed);
    });
    let cut_short = cut_short.into_inner();
    println!("{cut_short} of {} videos were not hot yet", runs.len());
    assert!(cut_short > runs.len() / 4);
}

/// Nodes hear of different lists, or keep an old one for minutes. In every other run, they also die.
#[test]
fn a_wrong_or_old_hot_list_never_costs_one_of_the_first_three_copies() {
    const STEPS: u64 = 12;
    let seeds: Vec<u64> = (0..24).collect();
    on_every_core(&seeds, |&seed| {
        let nodes_die = seed % 2 == 1;
        let dice = Dice::new(seed.rotate_left(24));
        let (map, live) = (map(1, &NODES, &[]), chunks(0..24, SIZE));
        old_chunks(seed, &map, &live).play(async move |script| {
            let draw_heat = || -> Hot {
                let ids = (1..=3).map(|byte| VideoId::from_bytes([byte; 16]));
                let hot = ids.filter(|_| dice.percent(50));
                hot.map(|id| {
                    (
                        id,
                        live.keys().copied().filter(|_| dice.percent(40)).collect(),
                    )
                })
                .collect()
            };
            let everyone = BTreeSet::new();
            script.set_heat(1, &live, &Hot::new(), &everyone);
            script.wait(SOON).await;
            script.counts.set(true);
            let mut copies = Vec::new();
            for version in 2..2 + STEPS {
                let cut_off = NODES.into_iter().filter(|_| dice.percent(30)).collect();
                script.set_heat(version, &live, &draw_heat(), &cut_off);
                script.wait(dice.millis(0..500)).await;
                if nodes_die && dice.percent(50) {
                    let victim = *dice.pick(&NODES);
                    let kind = *dice.pick(&[CrashKind::Kill, CrashKind::PowerCut]);
                    script.act(Act::Lose(victim, kind));
                    script.wait(dice.millis(5..3_000)).await;
                    script.act(Act::Start(victim));
                    let runs = || script.node(victim).running.borrow().is_some();
                    script.until(SOON, "it runs again", runs).await;
                }
                let longest = if dice.percent(20) { 40_000 } else { 5_000 };
                script.wait(dice.millis(0..longest)).await;
                copies.push(script.copies());
                let fewest = if nodes_die { 2 } else { 3 };
                assert!(script.fewest.get() >= fewest, "step {version}");
            }
            let least = live.len() * 3;
            assert!(
                copies.iter().any(|copies| *copies > least + 10),
                "{copies:?}"
            );

            let hot = draw_heat();
            script.set_heat(2 + STEPS, &live, &hot, &everyone);
            // Until then, the copies of a node that has died count as used.
            script.nodes.iter().for_each(|node| node.pass_time(UNUSED));
            let is_settled = || script.only_homes_have_while_hot(&NODES, &map, &all_of(&hot));
            script
                .until(TWO_ROUNDS, "only the homes have the chunks", is_settled)
                .await;
        });
    });
}

/// The other nodes have three copies of every chunk that node 1 lacks.
#[test]
fn an_extra_copy_waits_for_the_first_three() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        let (map, live) = (map(1, &NODES, &[]), chunks(0..80, SIZE));
        let is_needed = {
            let map = map.clone();
            move |id: &ChunkId| homes(&map, *id).contains(&1)
        };
        let mut setup = Setup::new(seed, map.clone());
        for (id, data) in &live {
            let ranked = homes_of(&map, *id, Homes::Five).into_iter();
            for node in ranked.filter(|node| *node != 1).take(3) {
                setup.put(node, [(*id, data.clone())]);
            }
        }
        setup.full = NODES[1..].iter().copied().collect();
        setup.play(async move |script| {
            script.set_heat(1, &live, &first(&live, live.len()), &BTreeSet::new());
            let arrived = RefCell::new(Vec::new());
            let all_there = || {
                let mut arrived = arrived.borrow_mut();
                let new = live.keys().filter(|id| script.node(1).has(**id));
                let new: Vec<_> = new.filter(|id| !arrived.contains(id)).collect();
                arrived.extend(new);
                arrived.len() == live.len()
            };
            script
                .until(EVERY + SOON, "node 1 has all chunks", all_there)
                .await;
            let arrived = arrived.into_inner();
            let needed = arrived.iter().filter(|id| is_needed(id)).count();
            let last = arrived.iter().rposition(|id| is_needed(id)).unwrap();
            assert!(needed > 2 * FETCHES && needed < live.len() - 2 * FETCHES);
            // A few are on their way at the same time.
            assert!(last < needed + FETCHES, "{last} {needed}");
        });
    });
}

/// With such a slow network, a round takes most of its time.
#[test]
fn hot_lists_in_quick_succession_do_not_hold_up_repair() {
    on_every_core(&[1, 2, 3], |&seed| {
        let took = |changes: bool| {
            let (map, live) = (map(1, &NODES, &[]), chunks(0..60, SIZE));
            let hot = first(&live, 1);
            let mut setup = Setup::new(seed, map.clone());
            setup.longest_delay = Duration::from_secs(1);
            setup.put(5, live.clone());
            let took = Rc::new(Cell::new(Duration::ZERO));
            let output = Rc::clone(&took);
            setup.play(async move |script| {
                let changing = async {
                    // Once a second, for longer than the test takes.
                    for version in 1..1_000 {
                        let is_hot = changes && version % 2 == 0;
                        let hot = if is_hot { &hot } else { &Hot::new() };
                        let version = if changes { version } else { 1 };
                        script.set_heat(version, &live, hot, &BTreeSet::new());
                        script.wait(Duration::from_secs(1)).await;
                    }
                };
                let all_there = || script.all_have(&map, &live);
                tokio::select! {
                    biased;
                    time = script.until(EVERY * 4, "all chunks are there", all_there) => output.set(time),
                    () = changing => {}
                }
            });
            took.get()
        };
        let (without, with) = (took(false), took(true));
        println!("{with:?} instead of {without:?}");
        assert!(with < without * 3 / 2, "{with:?} instead of {without:?}");
    });
}
