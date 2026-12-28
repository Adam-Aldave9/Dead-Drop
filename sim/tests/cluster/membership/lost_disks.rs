//! A metadata node comes back with an empty disk and gets the place of its old one, whoever dies on
//! the way.

use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
};

use video_meta::Members;
use video_sim::runs::on_every_core;

use super::*;
use crate::{
    clients::only_members,
    gateway::{PART, Proposals},
    lost_nodes::{DOWN, play_five},
    nodes::{FIVE, host},
    uploads::{Putter, all_joined, file},
};

const TICK: Duration = Duration::from_millis(1);
/// A node that is about to be replaced last checked in up to a second before it died.
const EARLIEST: Duration = Duration::from_millis(3_900);

/// How far the leader has got, as it sees it itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Stage {
    Refused,
    Learner,
    CaughtUp,
    /// Both the old and the new voters have to agree to every entry.
    Halfway,
    HalfwayStored,
    Voter,
    VoterStored,
    OnMap,
}

const AFTER_EACH_STEP: [Stage; 6] = [
    Stage::Learner,
    Stage::CaughtUp,
    Stage::Halfway,
    Stage::Voter,
    Stage::VoterStored,
    Stage::OnMap,
];

struct Loss {
    victim: NodeId,
    old: InstanceId,
    new: InstanceId,
    video: VideoId,
}

impl Script {
    async fn instance(&self, node: NodeId) -> InstanceId {
        self.until("the node runs", async || {
            let instance = async |node: &Running| node.instance_id;
            self.node(node).ask(instance).await
        })
        .await
    }

    async fn change_disk(&self, node: NodeId, disk: u32) -> InstanceId {
        let before = self.instance(node).await;
        self.act(Act::ChangeDisk(node, disk));
        self.env.clock.sleep(TICK * 2).await;
        let new = self.instance(node).await;
        assert_ne!(new, before);
        new
    }

    async fn commit_video(&self, node: NodeId) -> VideoId {
        let upload = self.open_upload(node).await;
        self.commit(node, upload.id).await
    }

    /// A node can answer without a leader only once it knows that the video is committed.
    async fn learns_of(&self, node: NodeId, video: VideoId) {
        self.until("the node has the video itself", async || {
            let state = async |node: &Running| node.metadata().state();
            self.node(node).ask(state).await?.video(video)
        })
        .await;
    }

    /// The video is committed right before that, so that there is something to lose.
    async fn lose_disk(&self, victim: NodeId) -> Loss {
        self.map(&NODES, 3).await;
        let video = self.commit_video(victim).await;
        self.lose_disk_after(victim, video).await
    }

    async fn lose_disk_after(&self, victim: NodeId, video: VideoId) -> Loss {
        let old = self.instance(victim).await;
        let new = self.change_disk(victim, 1).await;
        Loss {
            victim,
            old,
            new,
            video,
        }
    }

    async fn members(&self, node: NodeId) -> Option<Members> {
        self.node(node)
            .ask(async |node| node.metadata().members())
            .await
    }

    async fn stage(&self, leader: NodeId, loss: &Loss) -> Option<Stage> {
        let seen = async |node: &Running| (node.metadata().members(), node.metadata().state());
        let (members, state) = self.node(leader).ask(seen).await?;
        let on_map = state.cluster_map().nodes.get(&loss.victim)?.instance_id;
        let votes = members.voters.last()?.contains(&loss.new);
        Some(match (members.voters.len(), members.are_committed) {
            _ if on_map == loss.new => Stage::OnMap,
            (1, stored) if votes && stored => Stage::VoterStored,
            (1, _) if votes => Stage::Voter,
            (1, _) if !members.learners.contains(&loss.new) => Stage::Refused,
            (1, _) => {
                let new = async |node: &Running| node.metadata().state();
                let has_all = self.node(loss.victim).ask(new).await == Some(state);
                if has_all {
                    Stage::CaughtUp
                } else {
                    Stage::Learner
                }
            }
            (_, true) => Stage::HalfwayStored,
            (_, false) => Stage::Halfway,
        })
    }

    /// Returns the leader and how far it has got, which can be further than asked for.
    async fn reach(&self, wanted: Stage, loss: &Loss) -> (NodeId, Stage) {
        let start = self.env.clock.instant();
        loop {
            let leader = self.leader().await;
            while let Some(stage) = self.stage(leader, loss).await {
                if stage >= wanted {
                    return (leader, stage);
                }
                assert!(
                    self.env.clock.instant() - start < PATIENCE,
                    "{stage:?} instead of {wanted:?}"
                );
                self.env.clock.sleep(TICK).await;
            }
        }
    }

    /// Waits until the nodes that run now are the only members, all vote, and are on the map.
    async fn settled(&self, nodes: &[NodeId]) -> BTreeMap<NodeId, InstanceId> {
        self.until("every node has its place", async || {
            let map = self.map(nodes, 3).await;
            let on_map: BTreeMap<_, _> = map
                .nodes
                .iter()
                .map(|(id, node)| (*id, node.instance_id))
                .collect();
            for node in nodes {
                if self.instance(*node).await != on_map[node] {
                    return None;
                }
                if self.members(*node).await? != only_members(&map) {
                    return None;
                }
            }
            Some(on_map)
        })
        .await
    }

    /// The new instance has to count in full: with either of the others down, nothing works
    /// without it.
    async fn works_without_either_other(&self, loss: &Loss) {
        for down in self.others(loss.victim) {
            self.act(Act::Kill(down));
            let [one, other] = self.others(down);
            let upload = self.open_upload(one).await;
            let video = self.commit(other, upload.id).await;
            for video in [loss.video, video] {
                for node in [one, other] {
                    assert!(self.find_video(node, video).await.is_some());
                }
            }
            self.act(Act::Start(down));
            self.settled(&NODES).await;
        }
    }

    /// Nobody can change anything, but what is there can still be read.
    async fn only_plays(&self, node: NodeId, loss: &Loss) {
        for _ in 0..4 {
            let refused = self.try_propose(node, Change::OpenUpload).await;
            assert!(
                matches!(refused, Err(StoreError::Unavailable(_))),
                "{refused:?}"
            );
            assert!(self.find_video(node, loss.video).await.is_some());
        }
    }
}

fn seeds_and_victims(seeds: u64) -> Vec<(u64, NodeId)> {
    let seeds = 0..seeds;
    seeds
        .flat_map(|seed| NODES.map(|victim| (seed, victim)))
        .collect()
}

#[test]
fn a_node_that_lost_its_disk_gets_its_place_back() {
    let longest = Mutex::new(Duration::ZERO);
    on_every_core(&seeds_and_victims(8), |&(seed, victim)| {
        let (sender, took) = mpsc::channel();
        play(seed, async move |script| {
            let epoch = script.map(&NODES, 3).await.epoch;
            let loss = script.lose_disk(victim).await;
            let clock = &script.env.clock;
            let start = clock.instant();
            script.reach(Stage::Learner, &loss).await;
            let took = clock.instant() - start;
            assert!(took > EARLIEST, "{took:?}");
            let on_map = script.settled(&NODES).await;
            sender.send(clock.instant() - start).unwrap();
            assert_eq!(on_map[&victim], loss.new);
            assert_eq!(script.map(&NODES, 3).await.epoch, epoch.next());
            script.works_without_either_other(&loss).await;
        });
        let mut longest = longest.lock().unwrap();
        *longest = took.recv().unwrap().max(*longest);
    });
    let longest = longest.into_inner().unwrap();
    println!("the longest replacement took {longest:?}");
    assert!(longest < Duration::from_secs(12), "{longest:?}");
}

/// Until the change of the members is done, only one node with the data and a vote is left.
#[test]
fn a_leader_or_the_other_node_can_die_after_each_step() {
    let mut runs = Vec::new();
    for stage in AFTER_EACH_STEP {
        for (seed, victim) in seeds_and_victims(4) {
            runs.extend([true, false].map(|leader_dies| (stage, seed, victim, leader_dies)));
        }
    }
    let exact = Mutex::new(BTreeMap::<_, usize>::new());
    on_every_core(&runs, |&(wanted, seed, victim, leader_dies)| {
        let (sender, seen) = mpsc::channel();
        play(seed, async move |script| {
            let loss = script.lose_disk(victim).await;
            let (leader, stage) = script.reach(wanted, &loss).await;
            let [one, two] = script.others(victim);
            let other = if one == leader { two } else { one };
            let (killed, survivor) = if leader_dies {
                (leader, other)
            } else {
                (other, leader)
            };
            script.act(Act::Kill(killed));
            let mut goes_on = stage >= Stage::VoterStored;
            if stage <= Stage::HalfwayStored {
                script.env.clock.sleep(Duration::from_secs(1)).await;
                // If the killed node had just confirmed the change halfway, the leader completes it.
                let members = script.members(survivor).await.unwrap();
                goes_on = members.voters.len() == 1 && members.voters[0].contains(&loss.new);
                assert!(!goes_on || stage >= Stage::Halfway, "{stage:?}");
                if !goes_on {
                    script.only_plays(survivor, &loss).await;
                }
            }
            sender.send((stage, goes_on)).unwrap();
            if goes_on {
                let on_map = script.settled(&[victim, survivor]).await;
                assert_eq!(on_map[&victim], loss.new);
                script.open_upload(victim).await;
            }
            script.act(Act::Start(killed));
            assert_eq!(script.settled(&NODES).await[&victim], loss.new);
            script.works_without_either_other(&loss).await;
        });
        let (stage, goes_on) = seen.recv().unwrap();
        if stage == wanted && goes_on == (stage >= Stage::VoterStored) {
            *exact.lock().unwrap().entry(wanted).or_default() += 1;
        }
    });
    let exact = exact.into_inner().unwrap();
    println!("{exact:?}");
    assert!(exact.keys().eq(&AFTER_EACH_STEP), "{exact:?}");
}

/// Tries every moment around the change of the members, because some last less than a tick.
#[test]
fn a_leader_can_die_at_any_moment_of_the_change() {
    let runs: Vec<_> = (0..150).zip(NODES.into_iter().cycle()).collect();
    let halfway = AtomicUsize::new(0);
    on_every_core(&runs, |&(delay, victim)| {
        let (sender, left_halfway) = mpsc::channel();
        play(delay % 5, async move |script| {
            let loss = script.lose_disk(victim).await;
            let (leader, _) = script.reach(Stage::CaughtUp, &loss).await;
            script.env.clock.sleep(TICK * delay as u32 * 5).await;
            script.act(Act::Kill(leader));
            script.env.clock.sleep(Duration::from_secs(1)).await;
            let [survivor, _] = script.others(leader);
            let members = script.members(survivor).await.unwrap();
            sender.send(members.voters.len() == 2).unwrap();
            script.act(Act::Start(leader));
            assert_eq!(script.settled(&NODES).await[&victim], loss.new);
            script.works_without_either_other(&loss).await;
        });
        halfway.fetch_add(left_halfway.recv().unwrap().into(), Ordering::Relaxed);
    });
    let halfway = halfway.into_inner();
    println!("{halfway} leaders left the group halfway");
    assert!(halfway > 0);
}

/// It comes back as it was, with yet another empty disk, or with the first one.
#[test]
fn the_new_node_can_die_on_the_way() {
    let mut runs = Vec::new();
    for stage in [Stage::Learner, Stage::Halfway, Stage::VoterStored] {
        for (seed, victim) in seeds_and_victims(3) {
            runs.extend([1, 2, 0].map(|disk| (stage, seed, victim, disk)));
        }
    }
    on_every_core(&runs, |&(stage, seed, victim, disk)| {
        play(seed, async move |script| {
            let loss = script.lose_disk(victim).await;
            script.reach(stage, &loss).await;
            script.act(Act::Kill(victim));
            let others = script.others(victim);
            for _ in 0..8 {
                script.open_upload(others[0]).await;
                script.env.clock.sleep(Duration::from_secs(1)).await;
            }
            if stage == Stage::Learner {
                for node in others {
                    let members = script.members(node).await.unwrap();
                    assert!(
                        members
                            .voters
                            .iter()
                            .all(|voters| voters.contains(&loss.old))
                    );
                }
            }
            let expected = match disk {
                1 => {
                    script.act(Act::Start(victim));
                    loss.new
                }
                _ => {
                    script.act(Act::ChangeDisk(victim, disk));
                    script.env.clock.sleep(TICK * 2).await;
                    script.instance(victim).await
                }
            };
            assert_eq!(expected == loss.old, disk == 0);
            assert_eq!(script.settled(&NODES).await[&victim], expected);
            script.works_without_either_other(&loss).await;
        });
    });
}

/// Two machines have the same number. The one that is in the group keeps its place, also under a
/// new leader, until it dies or nobody can reach it. After that, the other one keeps the place.
#[test]
fn a_node_that_still_runs_is_not_replaced() {
    let runs = seeds_and_victims(3);
    let runs = runs
        .into_iter()
        .flat_map(|(seed, number)| [true, false].map(|dies| (seed, number, dies)));
    on_every_core(&runs.collect::<Vec<_>>(), |&(seed, number, dies)| {
        play(seed, async move |script| {
            let clock = &script.env.clock;
            let map = script.map(&NODES, 3).await;
            script.act(Act::StartTwin(number));
            for _ in 0..2 {
                keeps_its_place(&script, &map).await;
                let leader = script.leader().await;
                if leader != number {
                    script.act(Act::Kill(leader));
                    clock.sleep(Duration::from_secs(2)).await;
                    script.act(Act::Start(leader));
                }
            }
            keeps_its_place(&script, &map).await;

            let away = Duration::from_secs(20);
            let start = clock.instant();
            script.act(if dies {
                Act::Kill(number)
            } else {
                Act::CutOff(number, away)
            });
            let others = script.others(number);
            let twin = script.twin.borrow().clone().unwrap();
            let twin = twin.ask(async |node| node.instance_id);
            let twin = twin.await.unwrap();
            script
                .until("the twin has the place", async || {
                    (script.settled(&others).await[&number] == twin).then_some(())
                })
                .await;
            assert!(clock.instant() - start > EARLIEST);
            let map = script.map(&others, 3).await;
            assert_eq!(map.nodes[&number].address, format!("twin-{number}:9000"));

            let passed = clock.instant() - start;
            clock.sleep(away.saturating_sub(passed)).await;
            if dies {
                script.act(Act::Start(number));
            }
            for _ in 0..12 {
                clock.sleep(Duration::from_secs(1)).await;
                assert_eq!(script.settled(&others).await[&number], twin);
                assert_eq!(script.map(&others, 3).await, map);
            }
        });
    });
}

async fn keeps_its_place(script: &Script, map: &ClusterMap) {
    for _ in 0..12 {
        script.env.clock.sleep(Duration::from_secs(1)).await;
        assert_eq!(script.map(&NODES, 3).await, *map);
        script.settled(&NODES).await;
    }
}

#[test]
fn the_group_waits_for_the_third_node_before_it_replaces_a_disk() {
    on_every_core(&seeds_and_victims(3), |&(seed, victim)| {
        play(seed, async move |script| {
            script.map(&NODES, 3).await;
            let [away, left] = script.others(victim);
            script.act(Act::Kill(away));
            let video = script.commit_video(victim).await;
            script.learns_of(left, video).await;
            let loss = script.lose_disk_after(victim, video).await;
            script.env.clock.sleep(Duration::from_secs(10)).await;
            script.only_plays(left, &loss).await;
            script.act(Act::Start(away));
            assert_eq!(script.settled(&NODES).await[&victim], loss.new);
            script.works_without_either_other(&loss).await;
        });
    });
}

/// The leader dies when only the new instance has stored that it is a member. The first disk then
/// comes back and helps to elect a leader that never hears of that.
#[test]
fn a_node_that_the_group_has_forgotten_finds_the_leader() {
    const UNTIL_STORED: Duration = Duration::from_secs(12);
    let runs = seeds_and_victims(4).into_iter();
    let runs = runs.flat_map(|(seed, victim)| {
        // The leader that the new instance remembers refuses, or it does not answer at all.
        [true, false].map(|answers| (seed, victim, answers))
    });
    let forgotten = AtomicUsize::new(0);
    on_every_core(&runs.collect::<Vec<_>>(), |&(seed, victim, answers)| {
        let (sender, has_new_leader) = mpsc::channel();
        play(seed, async move |script| {
            let loss = script.lose_disk(victim).await;
            let first = script.leader().await;
            let [one, two] = script.others(victim);
            let other = if one == first { two } else { one };
            script.act(Act::CutLink(first, other, UNTIL_STORED));
            let is_learner = async |node| {
                let members = script.members(node).await?;
                Some(members.learners.contains(&loss.new))
            };
            script
                .until("the new instance is a member for itself", async || {
                    is_learner(victim).await?.then_some(())
                })
                .await;
            script.act(Act::Kill(first));
            assert_eq!(script.change_disk(victim, 0).await, loss.old);
            script.leader().await;
            script.act(Act::Start(first));
            script
                .until("the first leader has forgotten it", async || {
                    (!is_learner(first).await?).then_some(())
                })
                .await;

            assert_eq!(script.change_disk(victim, 1).await, loss.new);
            assert_eq!(is_learner(victim).await, Some(true));
            if !answers {
                // A cut link would refuse the connection at once.
                turmoil::hold(host(victim), host(first));
            }
            sender.send(script.leader().await == other).unwrap();
            assert_eq!(script.settled(&NODES).await[&victim], loss.new);
            if answers {
                script.works_without_either_other(&loss).await;
            }
        });
        forgotten.fetch_add(has_new_leader.recv().unwrap().into(), Ordering::Relaxed);
    });
    let forgotten = forgotten.into_inner();
    println!("{forgotten} nodes remembered the wrong leader");
    assert!(forgotten >= 12, "{forgotten}");
}

/// openraft would let a node without a vote lead. Once that node has caught up, it looks as good as
/// the other one.
#[test]
fn a_leader_never_hands_over_to_a_node_without_a_vote() {
    let runs = seeds_and_victims(10).into_iter();
    let runs = runs.flat_map(|(seed, victim)| {
        [Stage::Learner, Stage::CaughtUp].map(|stage| (stage, seed, victim))
    });
    on_every_core(&runs.collect::<Vec<_>>(), |&(wanted, seed, victim)| {
        play(seed, async move |script| {
            let loss = script.lose_disk(victim).await;
            let (leader, stage) = script.reach(wanted, &loss).await;
            assert!(stage <= Stage::CaughtUp);
            let [one, two] = script.others(victim);
            let other = if one == leader { two } else { one };
            let took = hand_over(&script, leader).await;
            assert!(took < SHORTER_THAN_AN_ELECTION, "{took:?}");
            assert_eq!(script.leader().await, other);
            assert_eq!(script.settled(&NODES).await[&victim], loss.new);
        });
    });
}

/// The chunks of the node are gone as well.
#[test]
fn real_uploads_complete_after_a_disk_was_replaced() {
    on_every_core(&seeds_and_victims(2), |&(seed, victim)| {
        let mut sim = video_sim::builder(seed)
            .simulation_duration(FOREVER)
            .build();
        let proposals = Proposals::default();
        let mut cluster = Cluster::start_with_gateways(&mut sim, seed, PART, &proposals);
        let script = Rc::new(Script::new(&cluster, seed));
        let playing = Rc::clone(&script);
        sim.client("cli", async move {
            let script = playing;
            all_joined(&script.nodes, &script.env).await;
            let putter = |gateway, number: u64| Putter {
                env: Env::simulated(!seed ^ (number << 8), SimDisk::new()),
                gateway,
            };
            let old = file(1, PART as usize * 3);
            let first = putter(victim, 1).put(&old).await;
            for node in NODES {
                script.learns_of(node, first.id).await;
            }
            let new = script.change_disk(victim, 1).await;
            let [one, two] = script.others(victim);
            script.act(Act::Kill(one));
            script.env.clock.sleep(Duration::from_secs(1)).await;
            assert!(putter(two, 2).play(&first).await == old);
            script.act(Act::Start(one));
            assert_eq!(script.settled(&NODES).await[&victim], new);

            for (number, down, up) in [(3, one, two), (4, two, one)] {
                script.act(Act::Kill(down));
                for (number, gateway) in [(number * 2, victim), (number * 2 + 1, up)] {
                    let data = file(number, PART as usize * 3 - 300);
                    let video = putter(gateway, number).put(&data).await;
                    for gateway in [victim, up] {
                        let player = putter(gateway, number + 20);
                        assert!(player.play(&video).await == data);
                        assert!(player.play(&first).await == old);
                    }
                }
                script.act(Act::Start(down));
                script.settled(&NODES).await;
            }
            Ok(())
        });
        script.run(&mut sim, &mut cluster, seed);
    });
}

const WITHOUT_METADATA: [NodeId; 2] = [FIVE[3], FIVE[4]];

impl Script {
    /// Waits until all five nodes know a map with this instance.
    async fn on_map(&self, node: NodeId, instance: InstanceId) -> ClusterMap {
        self.until("the new instance is on the map", async || {
            let map = self.map(&FIVE, 5).await;
            (map.nodes[&node].instance_id == instance).then_some(map)
        })
        .await
    }

    async fn members_stay(&self, before: &Members) {
        for node in NODES {
            assert_eq!(self.members(node).await.unwrap(), *before);
        }
    }
}

/// It has no place in the group, so only the map changes.
#[test]
fn a_node_without_metadata_that_lost_its_disk_gets_its_place_back() {
    #[derive(Debug, Clone, Copy)]
    enum Then {
        Nothing,
        LeaderDies,
        /// Its number is still taken after that, because the first new disk had it last.
        AnotherDisk,
    }
    let runs = (0..6).flat_map(|seed| {
        WITHOUT_METADATA.into_iter().flat_map(move |victim| {
            [Then::Nothing, Then::LeaderDies, Then::AnotherDisk].map(|then| (seed, victim, then))
        })
    });
    on_every_core(&runs.collect::<Vec<_>>(), |&(seed, victim, then)| {
        play_five(seed, async move |script| {
            let clock = &script.env.clock;
            let before = script.map(&FIVE, 5).await;
            let members = script.members(NODES[0]).await.unwrap();
            let new = script.change_disk(victim, 1).await;
            let mut start = clock.instant();
            let leader = script.leader().await;
            if let Then::LeaderDies = then {
                clock.sleep(Duration::from_millis(seed * 700)).await;
                script.act(Act::Kill(leader));
                clock.sleep(POLL).await;
                start = clock.instant();
                script.leader().await;
                script.act(Act::Start(leader));
            }
            let map = script.on_map(victim, new).await;
            let took = clock.instant() - start;
            assert!(took > EARLIEST, "{took:?}");
            assert_eq!(map.epoch, before.epoch.next());

            let mut expected = before.clone();
            expected.epoch = map.epoch;
            expected.nodes.get_mut(&victim).unwrap().instance_id = new;
            assert_eq!(map, expected);
            if let Then::AnotherDisk = then {
                for disk in [2, 0] {
                    let start = clock.instant();
                    let newer = script.change_disk(victim, disk).await;
                    script.on_map(victim, newer).await;
                    let took = clock.instant() - start;
                    assert!(took > EARLIEST, "{took:?}");
                }
                assert_eq!(script.map(&FIVE, 5).await.nodes, before.nodes);
            }
            script.members_stay(&members).await;
            script.open_upload(victim).await;
        });
    });
}

#[test]
fn a_node_that_was_marked_down_can_return_with_an_empty_disk() {
    let runs = (0..3).flat_map(|seed| FIVE.map(|victim| (seed, victim)));
    on_every_core(&runs.collect::<Vec<_>>(), |&(seed, victim)| {
        play_five(seed, async move |script| {
            let before = script.map(&FIVE, 5).await;
            script.act(Act::Kill(victim));
            script.env.clock.sleep(DOWN * 2).await;
            let others: Vec<_> = FIVE.into_iter().filter(|node| *node != victim).collect();
            let map = script.map(&others, 5).await;
            assert_eq!(map.epoch, before.epoch.next());
            assert_eq!(map.nodes[&victim].state, NodeState::Down);

            script.act(Act::ChangeDisk(victim, 1));
            script.env.clock.sleep(TICK * 2).await;
            let new = script.instance(victim).await;
            let map = script.on_map(victim, new).await;
            assert_eq!(map.epoch, before.epoch.next().next());
            assert_eq!(map.nodes[&victim].state, NodeState::Up);
            for node in NODES {
                let has_settled = async || {
                    let members = script.members(node).await?;
                    (members == only_members(&map)).then_some(())
                };
                script.until("the group has settled", has_settled).await;
            }
        });
    });
}

/// Two machines have the number of a node without metadata.
#[test]
fn a_node_without_metadata_that_still_runs_is_not_replaced() {
    let runs = (0..4).flat_map(|seed| [true, false].map(|dies| (seed, dies)));
    on_every_core(&runs.collect::<Vec<_>>(), |&(seed, dies)| {
        play_five(seed, async move |script| {
            let clock = &script.env.clock;
            let number = WITHOUT_METADATA[0];
            let before = script.map(&FIVE, 5).await;
            script.act(Act::StartTwin(number));
            for _ in 0..3 {
                for _ in 0..12 {
                    clock.sleep(Duration::from_secs(1)).await;
                    assert_eq!(script.map(&FIVE, 5).await, before);
                }
                let leader = script.leader().await;
                script.act(Act::Kill(leader));
                clock.sleep(Duration::from_secs(2)).await;
                script.act(Act::Start(leader));
            }

            let away = Duration::from_secs(20);
            let start = clock.instant();
            script.act(if dies {
                Act::Kill(number)
            } else {
                Act::CutOff(number, away)
            });
            let twin = script.twin.borrow().clone().unwrap();
            let twin = twin.ask(async |node| node.instance_id).await.unwrap();
            let others = [NODES[0], NODES[1], NODES[2], WITHOUT_METADATA[1]];
            let after = script
                .until("the twin has the place", async || {
                    let map = script.map(&others, 5).await;
                    (map.nodes[&number].instance_id == twin).then_some(map)
                })
                .await;
            assert!(clock.instant() - start > EARLIEST);
            assert_eq!(after.epoch, before.epoch.next());
            assert_eq!(after.nodes[&number].address, format!("twin-{number}:9000"));

            let passed = clock.instant() - start;
            clock.sleep(away.saturating_sub(passed)).await;
            if dies {
                script.act(Act::Start(number));
            }
            for _ in 0..12 {
                clock.sleep(Duration::from_secs(1)).await;
                assert_eq!(script.map(&others, 5).await, after);
            }
        });
    });
}
