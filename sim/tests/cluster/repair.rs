//! Five whole nodes lose one, and soon every chunk has three copies again.

use std::{collections::BTreeSet, rc::Rc, time::Duration};

use http_body_util::BodyExt;
use hyper::{Method, StatusCode, body::Bytes};
use reel_env::{Env, sim::SimDisk};
use reel_meta::SilenceLimits;
use reel_placement::rank;
use reel_sim::runs::on_every_core;
use reel_types::{
    ChunkId, ClusterMap, Homes, Missing, NodeChunks, NodeId,
    api::{ClusterStatus, Health, VideoInfo},
};

use crate::{
    gateway::{PART, Proposals},
    lost_nodes::{DOWN, ROUND, SUSPECT},
    membership::{Act, Script, play_with},
    nodes::{Cluster, FIVE, Node, Running},
    sweep::HOUR,
    uploads::{Putter, all_joined, file},
};

const HOMES: usize = 3;
/// A round starts every 30 seconds, or at once with a new map.
pub const EVERY: Duration = Duration::from_secs(30);
pub const SOON: Duration = Duration::from_secs(5);
/// Of every video.
pub const SIZE: usize = PART as usize * 6 - 300;
const POLL: Duration = Duration::from_millis(20);
/// Every node reads all its chunks this often.
const CHECK_PERIOD: Duration = Duration::from_secs(20);
/// A node that has just stored its first chunk begins to check one period later. The first round
/// after that can still ask a node that does not know of its own damage yet.
const UNTIL_REPLACED: Duration = Duration::from_secs(2 * 20 + 2 * 30 + 5);

/// Which of these chunks the node has. `None` if it is down.
pub async fn stored_on(node: &Node, chunks: &BTreeSet<ChunkId>) -> Option<BTreeSet<ChunkId>> {
    let asked = chunks.clone();
    let stored = async move |node: &Running| {
        let store = node.store.as_ref().unwrap();
        store.have(asked.iter().copied().collect()).await.unwrap()
    };
    let stored = node.ask(stored).await?;
    let stored = chunks.iter().zip(stored).filter(|(_, is_here)| *is_here);
    Some(stored.map(|(id, _)| *id).collect())
}

/// Whether every home of these chunks has good copies and knows it, on the map that this node
/// knows. No node reads a chunk for this.
pub async fn all_homes_have(
    nodes: &[Rc<Node>],
    map: &ClusterMap,
    chunks: &BTreeSet<ChunkId>,
) -> bool {
    all_homes_have_while_hot(nodes, map, chunks, &BTreeSet::new()).await
}

/// The same, but the hot ones among the chunks have five homes.
pub async fn all_homes_have_while_hot(
    nodes: &[Rc<Node>],
    map: &ClusterMap,
    chunks: &BTreeSet<ChunkId>,
    hot: &BTreeSet<ChunkId>,
) -> bool {
    for node in nodes {
        let is_mine = |id: &&ChunkId| is_one_of_the_homes(node.id, **id, map, homes_of(id, hot));
        let mine = chunks.iter().filter(is_mine);
        let mine: BTreeSet<_> = mine.copied().collect();
        if mine.is_empty() {
            continue;
        }
        if stored_on(node, &mine).await.as_ref() != Some(&mine) {
            return false;
        }
        let intact = node.intact_chunks().await;
        if !intact.is_some_and(|intact| intact.is_superset(&mine)) {
            return false;
        }
    }
    true
}

/// How many copies of these chunks are on nodes that are not their homes on this map.
pub async fn extra_copies(
    nodes: &[Rc<Node>],
    map: &ClusterMap,
    chunks: &BTreeSet<ChunkId>,
) -> usize {
    let mut extra = 0;
    for node in nodes {
        let stored = stored_on(node, chunks).await.unwrap_or_default();
        let extra_here = stored.iter().filter(|id| !is_home(node.id, **id, map));
        extra += extra_here.count();
    }
    extra
}

pub fn is_home(node: NodeId, chunk: ChunkId, map: &ClusterMap) -> bool {
    is_one_of_the_homes(node, chunk, map, Homes::Three)
}

pub fn homes_of(chunk: &ChunkId, hot: &BTreeSet<ChunkId>) -> Homes {
    if hot.contains(chunk) {
        Homes::Five
    } else {
        Homes::Three
    }
}

pub fn is_one_of_the_homes(node: NodeId, chunk: ChunkId, map: &ClusterMap, homes: Homes) -> bool {
    let mut homes = rank(chunk, &map.nodes).into_iter().take(homes.count());
    homes.any(|home| home == node)
}

pub fn chunks_of(data: &[u8]) -> impl Iterator<Item = ChunkId> {
    data.chunks(PART as usize).map(ChunkId::of)
}

/// The videos of a test, and the client that uploads and plays them.
pub struct Library {
    pub script: Rc<Script>,
    pub putter: Putter,
    pub videos: Vec<(VideoInfo, Vec<u8>)>,
}

impl Library {
    /// Waits until the first `size` nodes know each other.
    pub async fn new(script: Rc<Script>, seed: u64, size: usize) -> Self {
        let putter = Putter {
            env: Env::simulated(!seed.rotate_left(16), SimDisk::new()),
            gateway: FIVE[0],
        };
        all_joined(&script.nodes[..size], &putter.env).await;
        Self {
            script,
            putter,
            videos: Vec::new(),
        }
    }

    pub async fn upload(&mut self, gateway: NodeId) {
        self.putter.gateway = gateway;
        let number = self.videos.len() as u64;
        self.upload_file(&file(number, SIZE)).await;
    }

    pub async fn upload_file(&mut self, data: &[u8]) {
        let video = self.putter.put(data).await;
        self.videos.push((video, data.to_vec()));
    }

    pub async fn delete_last(&mut self) -> BTreeSet<ChunkId> {
        let (video, data) = self.videos.pop().unwrap();
        let path = format!("/v1/videos/{}", video.id);
        let answer = self.putter.send(Method::DELETE, &path, Bytes::new()).await;
        assert_eq!(answer.status(), StatusCode::NO_CONTENT);
        answer.into_body().collect().await.unwrap();
        chunks_of(&data).collect()
    }

    pub fn files(&self) -> impl Iterator<Item = Vec<u8>> {
        self.videos.iter().map(|(_, data)| data.clone())
    }

    pub fn chunks(&self) -> BTreeSet<ChunkId> {
        let videos = self.videos.iter();
        videos.flat_map(|(_, data)| chunks_of(data)).collect()
    }

    /// The nodes that should have this chunk.
    async fn homes(&self, chunk: ChunkId) -> Vec<NodeId> {
        let map = self.script.known_map(FIVE[0]).await;
        rank(chunk, &map.nodes).into_iter().take(HOMES).collect()
    }

    /// What the web page of this node shows, once every node that is not Down has counted.
    async fn missing(&mut self, gateway: NodeId) -> Option<Missing> {
        self.putter.gateway = gateway;
        let answer = self.putter.send(Method::GET, "/v1/cluster", Bytes::new());
        let body = answer.await.into_body().collect().await.unwrap().to_bytes();
        let status: ClusterStatus = serde_json::from_slice(&body).unwrap();
        let mut homes = status
            .nodes
            .iter()
            .filter(|node| node.health != Health::Down);
        let have_counted = homes.all(|node| {
            let last = node.last_check_in;
            last.is_some_and(|last| last.missing.is_some())
        });
        have_counted.then_some(status.missing)
    }

    async fn until_missing(&mut self, gateway: NodeId, expected: Missing) {
        let start = self.putter.env.clock.instant();
        loop {
            let missing = self.missing(gateway).await;
            if missing == Some(expected) {
                return;
            }
            let waited = self.putter.env.clock.instant() - start;
            assert!(
                waited < UNTIL_REPLACED,
                "{missing:?} instead of {expected:?}"
            );
            self.putter.env.clock.sleep(POLL * 10).await;
        }
    }

    /// Returns how long it took.
    pub async fn until_all_have_three_copies(&self, on: &[NodeId], limit: Duration) -> Duration {
        let clock = &self.putter.env.clock;
        let (chunks, start) = (self.chunks(), clock.instant());
        let map = self.script.known_map(on[0]).await;
        let mut nodes = self.script.nodes.clone();
        nodes.retain(|node| on.contains(&node.id));
        while !all_homes_have(&nodes, &map, &chunks).await {
            let waited = clock.instant() - start;
            assert!(waited < limit, "some chunks lack copies after {waited:?}");
            clock.sleep(POLL).await;
        }
        clock.instant() - start
    }

    /// Without a leader, a gateway can only answer for the videos that it has heard of by then.
    pub async fn until_known_on(&self, on: &[NodeId]) {
        let knows_all = |node: &NodeId| {
            let state = self.script.node(*node).state().unwrap();
            let mut videos = self.videos.iter();
            videos.all(|(video, _)| state.video(video.id).is_some())
        };
        let clock = &self.putter.env.clock;
        let start = clock.instant();
        while !on.iter().all(knows_all) {
            assert!(clock.instant() - start < SOON, "a node lacks a video");
            clock.sleep(POLL).await;
        }
    }

    /// Lets a day pass, after which every chunk has exactly three copies on these nodes.
    pub async fn until_only_homes_have_copies(&self, on: &[NodeId]) {
        self.until_all_have_three_copies(on, EVERY + SOON).await;
        for node in &self.script.nodes {
            node.pass_time(HOUR * 24);
        }
        let clock = &self.putter.env.clock;
        let (chunks, start) = (self.chunks(), clock.instant());
        let map = self.script.known_map(on[0]).await;
        let mut nodes = self.script.nodes.clone();
        nodes.retain(|node| on.contains(&node.id));
        loop {
            let extra = extra_copies(&nodes, &map, &chunks).await;
            if extra == 0 {
                break;
            }
            let waited = clock.instant() - start;
            assert!(waited < EVERY * 2 + SOON, "{extra} extra copies are left");
            clock.sleep(POLL).await;
        }
        assert!(all_homes_have(&nodes, &map, &chunks).await);
    }

    pub async fn play_all(&mut self, through: &[NodeId]) {
        for gateway in through {
            self.putter.gateway = *gateway;
            for (video, data) in &self.videos {
                assert!(self.putter.play(video).await == *data, "{video:?}");
            }
        }
    }
}

pub fn play(seed: u64, test: impl AsyncFnOnce(Library) + 'static) {
    let silence = SilenceLimits::new(SUSPECT, DOWN).unwrap();
    let start = |sim: &mut turmoil::Sim<'_>| {
        let proposals = Proposals::default();
        let cluster = Cluster::start_five_with_gateways(sim, seed, PART, &proposals, silence);
        cluster.check_disks_within(CHECK_PERIOD);
        cluster
    };
    play_with(seed, start, async move |script| {
        test(Library::new(script, seed, FIVE.len()).await).await;
    });
}

#[derive(Debug, Clone, Copy)]
enum Return {
    WithItsDisk,
    WithAnEmptyDisk,
}

#[test]
fn a_lost_node_is_made_up_for_and_gets_what_it_missed_when_it_returns() {
    let runs: Vec<_> = (1..=2)
        .flat_map(|seed| FIVE.map(|lost| (seed, lost)))
        .flat_map(|(seed, lost)| {
            [Return::WithItsDisk, Return::WithAnEmptyDisk].map(|how| (seed, lost, how))
        })
        .collect();
    on_every_core(&runs, |&(seed, lost, how)| {
        play(seed, async move |mut library| {
            for gateway in FIVE {
                library.upload(gateway).await;
            }
            library
                .until_all_have_three_copies(&FIVE, EVERY + SOON)
                .await;

            let script = Rc::clone(&library.script);
            script.act(Act::Kill(lost));
            let others: Vec<_> = FIVE.into_iter().filter(|node| *node != lost).collect();
            library.putter.env.clock.sleep(DOWN + ROUND * 6).await;
            script.until_down(&others, &[lost]).await;
            library.until_all_have_three_copies(&others, SOON).await;
            library.until_missing(others[0], Missing::default()).await;
            library.play_all(&others).await;

            library.upload(others[0]).await;
            library.upload(others[1]).await;
            let deleted = library.delete_last().await;
            script.act(match how {
                Return::WithItsDisk => Act::Start(lost),
                Return::WithAnEmptyDisk => Act::ChangeDisk(lost, 1),
            });
            script.until_down(&FIVE, &[]).await;
            library.until_all_have_three_copies(&FIVE, SOON).await;
            library.play_all(&FIVE).await;
            library.until_only_homes_have_copies(&FIVE).await;
            library.play_all(&FIVE).await;
            library.putter.env.clock.sleep(EVERY * 2).await;
            let fetched = stored_on(script.node(lost), &deleted).await.unwrap();
            assert_eq!(fetched, BTreeSet::new());
            library.until_missing(lost, Missing::default()).await;
        });
    });
}

/// No node hears of it: the map stays the same, and so does the list.
#[test]
fn a_copy_that_an_upload_left_out_is_made_within_a_round() {
    on_every_core(&FIVE, |&away| {
        play(away.get(), async move |mut library| {
            let script = Rc::clone(&library.script);
            script.act(Act::CutOff(away, SUSPECT));
            let others = FIVE.into_iter().filter(|node| *node != away);
            for gateway in others {
                library.upload(gateway).await;
            }
            let epoch = script.known_map(away).await.epoch;
            let limit = SUSPECT + EVERY + SOON;
            library.until_all_have_three_copies(&FIVE, limit).await;
            library.until_only_homes_have_copies(&FIVE).await;
            assert_eq!(script.known_map(away).await.epoch, epoch);
        });
    });
}

#[test]
fn damaged_copies_are_replaced_although_nobody_plays_the_video() {
    let runs: Vec<_> = (1..=2)
        .flat_map(|damaged| (0..3).map(move |seed| (damaged, seed)))
        .collect();
    on_every_core(&runs, |&(damaged, seed)| {
        play(seed, async move |mut library| {
            for gateway in FIVE {
                library.upload(gateway).await;
            }
            library
                .until_all_have_three_copies(&FIVE, EVERY + SOON)
                .await;
            let chunks = library.chunks().into_iter();
            for chunk in chunks.skip(seed as usize).step_by(10) {
                for home in &library.homes(chunk).await[..damaged] {
                    library.script.node(*home).damage(chunk).await;
                }
            }
            let took = library
                .until_all_have_three_copies(&FIVE, UNTIL_REPLACED)
                .await;
            assert!(took > Duration::ZERO, "nothing was damaged");
            library.until_missing(FIVE[4], Missing::default()).await;
            library.play_all(&FIVE).await;
        });
    });
}

/// Repair cannot help then, but the page says so, and the same file can be uploaded again.
#[test]
fn a_chunk_that_no_node_has_is_reported_until_somebody_uploads_it_again() {
    on_every_core(&[1, 2, 3, 4], |&seed| {
        play(seed, async move |mut library| {
            for gateway in FIVE {
                library.upload(gateway).await;
            }
            library
                .until_all_have_three_copies(&FIVE, EVERY + SOON)
                .await;
            library.until_missing(FIVE[3], Missing::default()).await;

            let (_, data) = library.videos[seed as usize].clone();
            let chunk = chunks_of(&data).nth(seed as usize).unwrap();
            for home in library.homes(chunk).await {
                library.script.node(home).damage(chunk).await;
            }
            let lost = Missing { copies: 3, lost: 3 };
            for gateway in [FIVE[3], FIVE[0]] {
                library.until_missing(gateway, lost).await;
            }
            library.putter.env.clock.sleep(EVERY * 2).await;
            assert_eq!(library.missing(FIVE[4]).await, Some(lost));

            library.putter.put(&data).await;
            library.until_all_have_three_copies(&FIVE, SOON).await;
            library.until_missing(FIVE[4], Missing::default()).await;
            library.play_all(&FIVE).await;
        });
    });
}
