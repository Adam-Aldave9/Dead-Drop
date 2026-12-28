//! A silent node is suspected and then marked Down, once and by one leader after another, and it
//! returns when it can be heard again.

use std::{
    cell::Cell,
    rc::Rc,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use video_meta::SilenceLimits;
use video_sim::runs::on_every_core;
use video_types::{Change, ClusterMap, Epoch, NodeId, NodeState, api::Health};

use crate::{
    membership::{Act, FOREVER, Script, health_of, play_with},
    nodes::{Cluster, FIVE, NODES, Running},
};

pub const SUSPECT: Duration = Duration::from_secs(5);
pub const DOWN: Duration = Duration::from_secs(12);
/// A node checks in once a second, so the leader may last have heard from it this long before it
/// fell silent. Messages take up to 20 ms, and the leader looks once a second.
pub const ROUND: Duration = Duration::from_millis(1_100);
const TIME_TO_ELECT: Duration = Duration::from_secs(3);
const POLL: Duration = Duration::from_millis(20);
const FIRST: NodeId = FIVE[3];
const SECOND: NodeId = FIVE[4];

pub fn play_five(seed: u64, test: impl AsyncFnOnce(Rc<Script>) + 'static) {
    let silence = SilenceLimits::new(SUSPECT, DOWN).unwrap();
    play_with(
        seed,
        |sim| Cluster::start_five(sim, seed, silence),
        async |script| {
            let map = script.map(&FIVE, 5).await;
            assert_eq!(map.epoch, Epoch::new(5));
            test(script).await;
        },
    );
}

/// The nodes that are marked Down.
fn down(map: &ClusterMap) -> Vec<NodeId> {
    let nodes = map.nodes.iter();
    let down = nodes.filter(|(_, node)| node.state == NodeState::Down);
    down.map(|(id, _)| *id).collect()
}

impl Script {
    pub async fn known_map(&self, node: NodeId) -> ClusterMap {
        let known = async |node: &Running| ClusterMap::clone(&node.map.current());
        self.node(node).ask(known).await.unwrap()
    }

    pub async fn suspects(&self, node: NodeId) -> Vec<NodeId> {
        let named = async |node: &Running| node.map.suspects().iter().copied().collect();
        self.node(node).ask(named).await.unwrap()
    }

    /// Waits until these nodes know a map on which exactly those are Down.
    pub async fn until_down(&self, nodes: &[NodeId], expected: &[NodeId]) -> ClusterMap {
        self.until("the right nodes are Down", async || {
            let mut maps = Vec::new();
            for node in nodes {
                let known = async |node: &Running| ClusterMap::clone(&node.map.current());
                maps.push(self.node(*node).ask(known).await?);
            }
            let same = maps.iter().all(|map| *map == maps[0]);
            (same && down(&maps[0]) == expected).then(|| maps.remove(0))
        })
        .await
    }

    /// Makes sure that the map of these nodes stays the same.
    async fn stays(&self, nodes: &[NodeId], map: &ClusterMap, time: Duration) {
        let clock = &self.env.clock;
        let start = clock.instant();
        while clock.instant() - start < time {
            for node in nodes {
                assert_eq!(self.known_map(*node).await, *map);
            }
            clock.sleep(Duration::from_millis(200)).await;
        }
    }
}

fn all_but(gone: NodeId) -> Vec<NodeId> {
    FIVE.into_iter().filter(|node| *node != gone).collect()
}

#[derive(Debug, Clone, Copy)]
enum Victim {
    Leader,
    Follower,
    WithoutMetadata,
}

const VICTIMS: [Victim; 3] = [Victim::Leader, Victim::Follower, Victim::WithoutMetadata];

fn runs<T: Copy>(seeds: u64, kinds: &[T]) -> Vec<(u64, T)> {
    (1..=seeds)
        .flat_map(|seed| kinds.iter().map(move |kind| (seed, *kind)))
        .collect()
}

#[test]
fn a_lost_node_is_suspected_and_then_marked_down_in_one_new_epoch() {
    on_every_core(&runs(6, &VICTIMS), |&(seed, victim)| {
        play_five(seed, async move |script| {
            let clock = &script.env.clock;
            clock.sleep(Duration::from_millis(seed * 170)).await;
            let leader = script.leader().await;
            let (lost, extra) = match victim {
                // The next leader starts to count when it is elected.
                Victim::Leader => (leader, TIME_TO_ELECT),
                Victim::Follower => (script.others(leader)[0], Duration::ZERO),
                Victim::WithoutMetadata => (FIRST, Duration::ZERO),
            };
            let before = script.known_map(leader).await;
            script.act(Act::Kill(lost));
            let start = clock.instant();
            let survivors = all_but(lost);
            let mut all_suspect_it = false;
            loop {
                clock.sleep(POLL).await;
                let passed = clock.instant() - start;
                let mut maps = Vec::new();
                let mut suspected = 0;
                for node in &survivors {
                    maps.push(script.known_map(*node).await);
                    let suspects = script.suspects(*node).await;
                    if suspects == [lost] {
                        suspected += 1;
                    } else {
                        assert_eq!(suspects, [], "{passed:?}");
                    }
                }
                all_suspect_it |= suspected == survivors.len();
                assert!(suspected == 0 || passed > SUSPECT - ROUND, "{passed:?}");
                if maps.iter().all(|map| *map == before) {
                    let limit = DOWN + extra + ROUND * 3;
                    assert!(passed < limit, "{lost} is not Down after {passed:?}");
                    let limit = SUSPECT + extra + ROUND * 3;
                    assert!(all_suspect_it || passed < limit, "{passed:?}");
                    continue;
                }
                assert!(passed > DOWN - ROUND, "Down after only {passed:?}");
                assert!(all_suspect_it);
                break;
            }
            let after = script.until_down(&survivors, &[lost]).await;
            assert_eq!(after.epoch, Epoch::new(6));
            let mut expected = before.clone();
            expected.epoch = after.epoch;
            expected.nodes.get_mut(&lost).unwrap().state = NodeState::Down;
            assert_eq!(after, expected);
            script.stays(&survivors, &after, DOWN * 2).await;
            for &node in &survivors {
                assert_eq!(script.suspects(node).await, []);
                let status = script.status(node).await;
                assert_eq!(health_of(&status, lost), Health::Down);
            }
            // The group still counts on the node's vote, and goes on without it.
            script.open_upload(survivors[0]).await;

            script.act(Act::Start(lost));
            let after = script.until_down(&FIVE, &[]).await;
            assert_eq!(after.epoch, Epoch::new(7));
            assert_eq!(after.nodes, before.nodes);
            script.stays(&FIVE, &after, ROUND * 3).await;
        });
    });
}

/// The leader hears of a node up to a second before the silence and up to a second after it.
#[test]
fn a_silence_just_under_a_threshold_has_no_effect_and_one_just_over_it_does() {
    #[derive(Debug, Clone, Copy)]
    enum Expected {
        Nothing,
        Suspect,
        Down,
    }
    let silences = [
        (SUSPECT - ROUND, Expected::Nothing),
        (SUSPECT + ROUND * 2, Expected::Suspect),
        (DOWN - ROUND, Expected::Suspect),
        (DOWN + ROUND, Expected::Down),
    ];
    on_every_core(&runs(12, &silences), |&(seed, (silence, expected))| {
        play_five(seed, async move |script| {
            let clock = &script.env.clock;
            clock.sleep(Duration::from_millis(seed * 90)).await;
            let leader = script.leader().await;
            let before = script.known_map(leader).await;
            script.act(Act::CutOff(FIRST, silence));
            let start = clock.instant();
            let (mut was_suspected, mut was_down) = (false, false);
            while clock.instant() - start < DOWN + ROUND * 4 {
                clock.sleep(POLL).await;
                was_suspected |= !script.suspects(leader).await.is_empty();
                was_down |= !down(&script.known_map(leader).await).is_empty();
            }
            let after = script.known_map(leader).await;
            assert_eq!(after.nodes, before.nodes);
            assert_eq!(script.suspects(leader).await, []);
            let (suspected, is_down, epoch) = match expected {
                Expected::Nothing => (false, false, 5),
                Expected::Suspect => (true, false, 5),
                Expected::Down => (true, true, 7),
            };
            let seen = (was_suspected, was_down, after.epoch);
            assert_eq!(seen, (suspected, is_down, Epoch::new(epoch)), "{silence:?}");
        });
    });
}

/// How long after a node dies the leader has committed that it is Down, in the run with this seed.
fn time_of_down(seed: u64) -> Duration {
    let time = Rc::new(Cell::new(Duration::ZERO));
    let output = Rc::clone(&time);
    play_five(seed, async move |script| {
        let leader = script.leader().await;
        script.act(Act::Kill(SECOND));
        let clock = &script.env.clock;
        let start = clock.instant();
        let committed =
            async |node: &Running| down(node.metadata().state().cluster_map()) == [SECOND];
        while script.node(leader).ask(committed).await != Some(true) {
            clock.sleep(Duration::from_millis(1)).await;
        }
        output.set(clock.instant() - start);
    });
    time.get()
}

/// Moments from 130 ms before that until 70 ms after. The leader proposes it on the way, and a
/// commit takes at most 40 ms.
fn around(time: Duration) -> impl Iterator<Item = Duration> {
    let steps = (0..=20).map(|step| Duration::from_millis(step * 10));
    steps.map(move |step| time - Duration::from_millis(130) + step)
}

#[test]
fn a_leader_that_dies_as_it_marks_a_node_down_leaves_that_to_the_next_one() {
    let seeds = [1, 2, 3];
    let runs: Vec<_> = seeds
        .into_iter()
        .flat_map(|seed| around(time_of_down(seed)).map(move |moment| (seed, moment)))
        .collect();
    let (at_once, later) = (AtomicUsize::new(0), AtomicUsize::new(0));
    on_every_core(&runs, |&(seed, moment)| {
        let took = Rc::new(Cell::new(Duration::ZERO));
        let output = Rc::clone(&took);
        play_five(seed, async move |script| {
            let leader = script.leader().await;
            script.act(Act::Kill(SECOND));
            let clock = &script.env.clock;
            clock.sleep(moment).await;
            script.act(Act::Kill(leader));
            let killed = clock.instant();
            clock.sleep(POLL).await;
            script.act(Act::Start(leader));
            let survivors = all_but(SECOND);
            let after = script.until_down(&survivors, &[SECOND]).await;
            output.set(clock.instant() - killed);
            assert_eq!(after.epoch, Epoch::new(6));
            script.stays(&survivors, &after, DOWN + ROUND * 3).await;
            script.act(Act::Start(SECOND));
            let after = script.until_down(&FIVE, &[]).await;
            assert_eq!(after.epoch, Epoch::new(7));
        });
        let took = took.get();
        // Either the old leader had done it, or the new one gives a fresh period.
        if took < TIME_TO_ELECT + ROUND * 2 {
            at_once.fetch_add(1, Ordering::Relaxed);
        } else {
            assert!(took > DOWN, "{took:?}");
            assert!(took < DOWN + TIME_TO_ELECT + ROUND * 3, "{took:?}");
            later.fetch_add(1, Ordering::Relaxed);
        }
    });
    let (at_once, later) = (at_once.into_inner(), later.into_inner());
    println!("the old leader was in time {at_once} times, and too late {later} times");
    assert!(at_once > 0 && later > 0, "{at_once} {later}");
}

#[test]
fn a_node_that_returns_as_it_is_marked_down_is_up_again_soon() {
    let runs: Vec<_> = [1, 2, 3]
        .into_iter()
        .flat_map(|seed| around(time_of_down(seed)).map(move |moment| (seed, moment)))
        .collect();
    let (stayed, returned) = (AtomicUsize::new(0), AtomicUsize::new(0));
    on_every_core(&runs, |&(seed, moment)| {
        let epoch = Rc::new(Cell::new(Epoch::default()));
        let output = Rc::clone(&epoch);
        play_five(seed, async move |script| {
            let before = script.known_map(SECOND).await;
            script.act(Act::Kill(SECOND));
            script.env.clock.sleep(moment).await;
            script.act(Act::Start(SECOND));
            script.env.clock.sleep(ROUND * 3).await;
            let after = script.known_map(SECOND).await;
            assert_eq!(after.nodes, before.nodes);
            script.stays(&FIVE, &after, ROUND * 3).await;
            output.set(after.epoch);
        });
        match epoch.get().get() {
            5 => stayed.fetch_add(1, Ordering::Relaxed),
            7 => returned.fetch_add(1, Ordering::Relaxed),
            other => panic!("epoch {other}"),
        };
    });
    let (stayed, returned) = (stayed.into_inner(), returned.into_inner());
    println!("the node came back in time {stayed} times, and too late {returned} times");
    assert!(stayed > 0 && returned > 0, "{stayed} {returned}");
}

#[test]
fn a_node_that_only_the_leader_cannot_reach_is_marked_down_and_goes_on() {
    let victims = [Victim::Follower, Victim::WithoutMetadata];
    on_every_core(&runs(5, &victims), |&(seed, victim)| {
        play_five(seed, async move |script| {
            let leader = script.leader().await;
            let lost = match victim {
                Victim::Leader | Victim::Follower => script.others(leader)[0],
                Victim::WithoutMetadata => FIRST,
            };
            let upload = script.open_upload(leader).await;
            let video = script.commit(leader, upload.id).await;
            let knows = async || {
                let asked = script
                    .node(lost)
                    .ask(async move |node| node.group.video(video).await);
                asked.await.unwrap().unwrap()
            };
            // A follower has to have it by itself, because it can ask nobody but the leader.
            script.env.clock.sleep(ROUND).await;
            assert_eq!(knows().await.unwrap().id, video);
            script.act(Act::CutLink(leader, lost, FOREVER));
            let informed = all_but(lost);
            let after = script.until_down(&informed, &[lost]).await;
            assert_eq!(after.epoch, Epoch::new(6));
            script.stays(&informed, &after, DOWN).await;
            // Nobody else took over, because the others still hear the leader.
            assert_eq!(script.leader().await, leader);
            script.propose(SECOND, Change::OpenUpload).await;
            assert_eq!(knows().await.unwrap().id, video);

            // Another leader can reach it.
            script.act(Act::Kill(leader));
            let survivors = all_but(leader);
            let after = script.until_down(&survivors, &[]).await;
            assert_eq!(after.epoch, Epoch::new(7));
        });
    });
}

#[test]
fn nobody_is_marked_down_while_there_is_no_leader() {
    on_every_core(&[1, 2, 3], |&seed| {
        play_five(seed, async |script| {
            let before = script.known_map(SECOND).await;
            for node in NODES {
                script.act(Act::Kill(node));
            }
            script.env.clock.sleep(DOWN * 2).await;
            for node in NODES {
                script.act(Act::Start(node));
            }
            script.leader().await;
            script.env.clock.sleep(ROUND * 3).await;
            script.stays(&FIVE, &before, DOWN).await;
        });
    });
}
