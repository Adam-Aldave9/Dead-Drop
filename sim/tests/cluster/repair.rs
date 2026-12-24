//! Five whole nodes lose one, and soon every chunk has three copies again.

use std::{collections::BTreeSet, rc::Rc, time::Duration};

use http_body_util::BodyExt;
use hyper::{Method, StatusCode, body::Bytes};
use reel_env::{Env, sim::SimDisk};
use reel_meta::SilenceLimits;
use reel_placement::rank;
use reel_sim::runs::on_every_core;
use reel_types::{ChunkId, ClusterMap, NodeChunks, NodeId, api::VideoInfo};

use crate::{
    gateway::{PART, Proposals},
    lost_nodes::{DOWN, ROUND, SUSPECT},
    membership::{Act, Script, play_with},
    nodes::{Cluster, FIVE, Node, Running},
    uploads::{Putter, all_joined, file},
};

const HOMES: usize = 3;
/// A round starts every 30 seconds, or at once with a new map.
pub const EVERY: Duration = Duration::from_secs(30);
pub const SOON: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(20);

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

/// Whether every home of these chunks has them, on the map that this node knows.
pub async fn all_homes_have(
    nodes: &[Rc<Node>],
    map: &ClusterMap,
    chunks: &BTreeSet<ChunkId>,
) -> bool {
    for node in nodes {
        let mine = chunks.iter().filter(|id| {
            let homes = rank(**id, &map.nodes).into_iter().take(HOMES);
            homes.into_iter().any(|home| home == node.id)
        });
        let mine: BTreeSet<_> = mine.copied().collect();
        if !mine.is_empty() && stored_on(node, &mine).await.as_ref() != Some(&mine) {
            return false;
        }
    }
    true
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
        let data = file(number, PART as usize * 6 - 300);
        self.videos.push((self.putter.put(&data).await, data));
    }

    async fn delete_last(&mut self) -> BTreeSet<ChunkId> {
        let (video, data) = self.videos.pop().unwrap();
        let path = format!("/v1/videos/{}", video.id);
        let answer = self.putter.send(Method::DELETE, &path, Bytes::new()).await;
        assert_eq!(answer.status(), StatusCode::NO_CONTENT);
        answer.into_body().collect().await.unwrap();
        chunks_of(&data).collect()
    }

    pub fn chunks(&self) -> BTreeSet<ChunkId> {
        let videos = self.videos.iter();
        videos.flat_map(|(_, data)| chunks_of(data)).collect()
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
        Cluster::start_five_with_gateways(sim, seed, PART, &proposals, silence)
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
            library.putter.env.clock.sleep(EVERY * 2).await;
            let fetched = stored_on(script.node(lost), &deleted).await.unwrap();
            assert_eq!(fetched, BTreeSet::new());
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
            assert_eq!(script.known_map(away).await.epoch, epoch);
        });
    });
}
