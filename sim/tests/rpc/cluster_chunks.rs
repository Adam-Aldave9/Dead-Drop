//! Chunks that are spread over several nodes, while some of these are slow, full, gone or ahead.

use std::{
    ops::RangeInclusive,
    path::Path,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::{StreamExt, stream::FuturesUnordered};
use reel_env::{Env, sim::SimDisk};
use reel_placement::rank;
use reel_rpc::{ClusterChunks, KnownMap, MetadataServices, RemoteChunks, Services};
use reel_storage::ChunkStore;
use reel_types::{
    ChunkId, Chunks, ClusterMap, Epoch, FailureDomain, InstanceId, Node as MapNode, NodeChunks,
    NodeId, NodeState, Reply, StoreError,
};
use turmoil::Sim;

use super::{CALL_TIME, NO_LIMIT, ROOT, Silent, accept, caller, data, no_map, open_stores};

pub const NODES: u64 = 5;
/// Far more than a call takes when nothing is wrong, and far less than a slow one.
pub const SOON: Duration = Duration::from_secs(1);
/// The longest that a message takes, unless a test wants a slower network.
pub const DELAY: Duration = Duration::from_millis(10);
/// The same as in the client.
const LATE_WRITES: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Mood {
    Normal,
    /// Takes this much longer to store or read a chunk.
    Slow(Duration),
    Full,
    /// Every read fails.
    Broken,
    /// Its next read fails, and later ones work again.
    BrokenOnce,
    /// Its disk damages each chunk before it reads it.
    Damaging,
    /// Sends other bytes than it was asked for.
    Lying,
}

struct Moody {
    env: Env,
    chunks: Arc<ChunkStore>,
    mood: Arc<Mutex<Mood>>,
    reads: Arc<AtomicUsize>,
}

impl Moody {
    fn damage(&self, id: ChunkId) {
        let name = id.to_string();
        let folder = Path::new(ROOT).join("chunks").join(&name[..2]);
        if let Ok(file) = self.env.disk.open(&folder.join(&name)) {
            let mut data = vec![0; file.size().unwrap() as usize];
            file.read_at(0, &mut data).unwrap();
            data[0] ^= 1;
            let file = self.env.disk.open_or_create(&folder.join(&name)).unwrap();
            file.write_at(0, &data).unwrap();
        }
    }
}

impl Chunks for Moody {
    fn put(&self, id: ChunkId, data: Bytes) -> Reply<'_, ()> {
        let mood = *self.mood.lock().unwrap();
        Box::pin(async move {
            match mood {
                Mood::Slow(delay) => self.env.clock.sleep(delay).await,
                Mood::Full => return Err(StoreError::Full),
                Mood::Normal | Mood::Broken | Mood::BrokenOnce | Mood::Damaging | Mood::Lying => {}
            }
            self.chunks.put(id, data).await
        })
    }

    fn get(&self, id: ChunkId) -> Reply<'_, Bytes> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let mut mood = self.mood.lock().unwrap();
        let current = *mood;
        if current == Mood::BrokenOnce {
            *mood = Mood::Normal;
        }
        Box::pin(async move {
            match current {
                Mood::Normal | Mood::Full => {}
                Mood::Slow(delay) => self.env.clock.sleep(delay).await,
                Mood::Broken | Mood::BrokenOnce => {
                    return Err(StoreError::Failed("the disk broke".into()));
                }
                Mood::Damaging => self.damage(id),
                Mood::Lying => return Ok(Bytes::from_static(b"something else")),
            }
            self.chunks.get(id).await
        })
    }

    fn confirm(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<Option<u32>>> {
        self.chunks.confirm(ids)
    }
}

impl NodeChunks for Moody {
    fn have(&self, ids: Vec<ChunkId>) -> Reply<'_, Vec<bool>> {
        self.chunks.have(ids)
    }
}

pub struct Node {
    mood: Arc<Mutex<Mood>>,
    map: Arc<KnownMap>,
    reads: Arc<AtomicUsize>,
}

impl Node {
    /// How many reads have reached it.
    pub fn reads(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
    }
}

/// What a test can do to the nodes, and the client that it tries.
pub struct Script {
    pub env: Env,
    pub nodes: Rc<Vec<Node>>,
    pub map: Arc<KnownMap>,
    pub chunks: ClusterChunks,
}

pub fn host(node: NodeId) -> String {
    format!("node-{node}")
}

fn map_of(epoch: u64, nodes: RangeInclusive<u64>) -> ClusterMap {
    let node = |number| {
        let id = NodeId::new(number);
        let node = MapNode {
            instance_id: InstanceId::from_bytes([number as u8; 16]),
            address: format!("{}:9000", host(id)),
            capacity: 1,
            failure_domain: FailureDomain::new(host(id)),
            state: NodeState::Up,
        };
        (id, node)
    };
    ClusterMap {
        epoch: Epoch::new(epoch),
        nodes: nodes.map(node).collect(),
    }
}

/// Starts five nodes, which all know a map with the first `mapped` of them.
pub fn start_nodes(sim: &mut Sim<'_>, mapped: u64) -> Rc<Vec<Node>> {
    let mut nodes = Vec::new();
    for number in 1..=NODES {
        let mood = Arc::new(Mutex::new(Mood::Normal));
        let reads = Arc::new(AtomicUsize::new(0));
        let map = no_map();
        map.learn(map_of(1, 1..=mapped));
        nodes.push(Node {
            mood: Arc::clone(&mood),
            map: Arc::clone(&map),
            reads: Arc::clone(&reads),
        });
        let env = Env::simulated(number, SimDisk::new());
        sim.host(host(NodeId::new(number)), move || {
            let (env, mood, map) = (env.clone(), Arc::clone(&mood), Arc::clone(&map));
            let reads = Arc::clone(&reads);
            async move {
                let (chunks, metadata) = open_stores(&env, NO_LIMIT).await;
                let connections = accept(&env).await;
                let chunks = Moody {
                    env,
                    chunks,
                    mood,
                    reads,
                };
                let services = Services {
                    chunks: Arc::new(chunks),
                    metadata: Some(MetadataServices {
                        metadata,
                        check_ins: Arc::new(Silent),
                        live_lists: Arc::new(Silent),
                        raft: Arc::new(Silent),
                    }),
                    map,
                };
                Ok(reel_rpc::serve(connections, services, std::future::pending()).await?)
            }
        });
    }
    Rc::new(nodes)
}

pub fn play(mapped: u64, test: impl AsyncFnOnce(&Script) + 'static) {
    play_with_delay(DELAY, mapped, test);
}

pub fn play_with_delay(longest: Duration, mapped: u64, test: impl AsyncFnOnce(&Script) + 'static) {
    let mut sim = reel_sim::builder(1)
        .max_message_latency(longest)
        .simulation_duration(Duration::from_secs(120))
        .build();
    let nodes = start_nodes(&mut sim, mapped);
    sim.client("caller", async move {
        test(&Script::new(nodes, mapped)).await;
        Ok(())
    });
    sim.run().unwrap();
}

impl Script {
    pub fn new(nodes: Rc<Vec<Node>>, mapped: u64) -> Self {
        let (env, map) = (caller(), no_map());
        map.learn(map_of(1, 1..=mapped));
        Self {
            chunks: ClusterChunks::new(env.clone(), Arc::clone(&map)),
            env,
            nodes,
            map,
        }
    }

    pub fn ranked(&self, id: ChunkId) -> Vec<NodeId> {
        rank(id, &self.map.current().nodes)
    }

    pub fn homes(&self, id: ChunkId) -> [NodeId; 3] {
        self.ranked(id)[..3].try_into().unwrap()
    }

    pub fn reads(&self, node: NodeId) -> usize {
        self.nodes[node.get() as usize - 1].reads()
    }

    pub fn tell_nodes(&self, map: &ClusterMap) {
        for node in &*self.nodes {
            node.map.learn(map.clone());
        }
    }

    pub fn set(&self, node: NodeId, mood: Mood) {
        *self.nodes[node.get() as usize - 1].mood.lock().unwrap() = mood;
    }

    pub async fn wait(&self, time: Duration) {
        self.env.clock.sleep(time).await;
    }

    /// Runs the work and returns how long it took.
    pub async fn time<T>(&self, work: impl Future<Output = T>) -> (T, Duration) {
        let start = self.env.clock.instant();
        let result = work.await;
        (result, self.env.clock.instant() - start)
    }

    pub fn only(&self, node: NodeId) -> RemoteChunks {
        let address = format!("{}:9000", host(node));
        RemoteChunks::new(self.env.clone(), &address, Arc::clone(&self.map)).unwrap()
    }

    /// Every node that has the chunk, home or not.
    pub async fn holders(&self, id: ChunkId) -> Vec<NodeId> {
        let mut holders = Vec::new();
        for node in (1..=NODES).map(NodeId::new) {
            if self.only(node).confirm(vec![id]).await.unwrap() != [None] {
                holders.push(node);
            }
        }
        holders
    }
}

fn sorted(nodes: impl Into<Vec<NodeId>>) -> Vec<NodeId> {
    let mut nodes = nodes.into();
    nodes.sort();
    nodes
}

pub fn vanish(node: NodeId) {
    turmoil::partition("caller", host(node));
}

/// Unlike a node that vanished, it does not even refuse a connection.
pub fn go_silent(node: NodeId) {
    turmoil::hold("caller", host(node));
}

fn come_back(node: NodeId) {
    turmoil::repair("caller", host(node));
}

#[track_caller]
pub fn assert_unavailable<T: std::fmt::Debug>(result: Result<T, StoreError>) {
    assert!(
        matches!(result, Err(StoreError::Unavailable(_))),
        "{result:?}"
    );
}

#[test]
fn a_chunk_goes_to_its_three_homes_and_to_no_other_node() {
    play(NODES, async |script| {
        for seed in 0..10 {
            let (id, data) = data(300_000, seed);
            script.chunks.put(id, data.clone()).await.unwrap();
            script.wait(SOON).await;
            assert_eq!(script.holders(id).await, sorted(script.homes(id)));
            assert_eq!(script.chunks.get(id).await.unwrap(), data);
        }
    });
}

#[test]
fn two_copies_are_enough_and_the_third_follows() {
    play(NODES, async |script| {
        for (seed, slow) in [0, 1, 2].into_iter().enumerate() {
            let (id, data) = data(300_000, seed as u8);
            let homes = script.homes(id);
            script.set(homes[slow], Mood::Slow(SOON * 3));
            let (stored, took) = script.time(script.chunks.put(id, data)).await;
            stored.unwrap();
            assert!(took < SOON, "{took:?}");
            let others = homes.into_iter().filter(|home| *home != homes[slow]);
            assert_eq!(script.holders(id).await, sorted(others.collect::<Vec<_>>()));
            script.wait(SOON * 4).await;
            assert_eq!(script.holders(id).await, sorted(homes));
            script.set(homes[slow], Mood::Normal);
        }
    });
}

#[test]
fn a_write_needs_two_copies_whatever_the_third_home_does() {
    play(NODES, async |script| {
        let (id, data) = data(1_000, 1);
        let [first, second, third] = script.homes(id);

        vanish(first);
        let (stored, took) = script.time(script.chunks.put(id, data.clone())).await;
        stored.unwrap();
        assert!(took < SOON, "{took:?}");

        vanish(second);
        let (failed, took) = script.time(script.chunks.put(id, data.clone())).await;
        assert_unavailable(failed);
        assert!(took <= CALL_TIME, "{took:?}");
        come_back(first);
        script.chunks.put(id, data.clone()).await.unwrap();
        come_back(second);

        // The third home could still take it, so the client should try again.
        script.set(first, Mood::Full);
        script.chunks.put(id, data.clone()).await.unwrap();
        vanish(second);
        assert_unavailable(script.chunks.put(id, data.clone()).await);
        script.set(third, Mood::Full);
        let full = script.chunks.put(id, data).await;
        assert!(matches!(full, Err(StoreError::Full)), "{full:?}");
    });
}

#[test]
fn one_silent_home_delays_nobody_and_two_delay_no_longer_than_one_call() {
    play(3, async |script| {
        let (id, data) = data(1_000, 1);
        for (silent, limit) in [(1, SOON), (2, CALL_TIME)] {
            go_silent(NodeId::new(silent));
            let (stored, took) = script.time(script.chunks.put(id, data.clone())).await;
            assert!(took <= limit, "{took:?}");
            let (sizes, took) = script.time(script.chunks.confirm(vec![id])).await;
            assert!(took <= limit, "{took:?}");
            if silent == 1 {
                stored.unwrap();
                assert_eq!(sizes.unwrap(), [Some(1_000)]);
            } else {
                assert_unavailable(stored);
                assert_unavailable(sizes);
            }
        }
    });
}

#[test]
fn a_node_that_knows_no_other_node_stores_and_finds_nothing() {
    play(0, async |script| {
        let (id, data) = data(1_000, 1);
        assert_unavailable(script.chunks.get(id).await);
        assert_unavailable(script.chunks.put(id, data).await);
        assert_unavailable(script.chunks.confirm(vec![id]).await);
        assert_eq!(script.chunks.confirm(Vec::new()).await.unwrap(), []);
    });
}

#[test]
fn only_so_many_writes_go_on_without_their_callers() {
    play(3, async |script| {
        let slow = NodeId::new(1);
        script.set(slow, Mood::Slow(SOON * 5));
        let put = async |seed: usize| {
            let (id, data) = data(1_000, seed as u8);
            script.chunks.put(id, data).await.unwrap();
        };
        let several = |seeds: RangeInclusive<usize>| {
            let puts = seeds.map(&put).collect::<FuturesUnordered<_>>();
            async move { puts.count().await }
        };
        let (_, took) = script.time(several(1..=LATE_WRITES)).await;
        assert!(took < SOON, "{took:?}");

        // It still succeeds, but its caller has to wait for all three copies.
        let (_, took) = script.time(put(LATE_WRITES + 1)).await;
        assert!(took >= SOON * 5, "{took:?}");
        let (last, _) = data(1_000, LATE_WRITES as u8 + 1);
        assert_eq!(script.holders(last).await.len(), 3);

        // By now the others are done, so there is room again.
        let (_, took) = script.time(several(20..=20 + LATE_WRITES - 1)).await;
        assert!(took < SOON, "{took:?}");
    });
}

#[test]
fn a_shutdown_waits_a_moment_for_the_last_copies_and_then_ends_them() {
    for (delay, is_stored) in [(SOON, true), (SOON * 6, false)] {
        play(3, async move |script| {
            let (id, chunk) = data(1_000, 1);
            let slow = NodeId::new(1);
            script.set(slow, Mood::Slow(delay));
            script.chunks.put(id, chunk).await.unwrap();
            let ((), took) = script.time(script.chunks.shutdown()).await;
            assert!(took <= SOON * 4, "{took:?}");
            assert_eq!(script.holders(id).await.contains(&slow), is_stored);
            script.wait(delay * 2).await;
            assert_eq!(script.holders(id).await.contains(&slow), is_stored);

            // Nothing goes on without its caller any more.
            let (id, chunk) = data(1_000, 2);
            let (stored, took) = script.time(script.chunks.put(id, chunk)).await;
            stored.unwrap();
            assert!(took >= delay, "{took:?}");
            assert_eq!(script.holders(id).await.len(), 3);
        });
    }
}

#[test]
fn a_chunk_is_confirmed_only_with_two_copies() {
    play(NODES, async |script| {
        let mut ids = Vec::new();
        for copies in 0..=3 {
            let (id, data) = data(1_000 + copies, copies as u8);
            for home in &script.homes(id)[..copies] {
                script.only(*home).put(id, data.clone()).await.unwrap();
            }
            ids.push(id);
        }
        // The order and the repetitions stay as they were.
        let asked = [3, 1, 0, 2, 1, 2].map(|copies| ids[copies]);
        let sizes = script.chunks.confirm(asked.into()).await.unwrap();
        let expected = [Some(1_003), None, None, Some(1_002), None, Some(1_002)];
        assert_eq!(sizes, expected);
    });
}

#[test]
fn a_missing_home_leaves_a_chunk_confirmed_missing_or_unknown() {
    play(3, async |script| {
        let [(both, both_data), (one, one_data)] = [data(1_000, 1), data(1_000, 2)];
        let [first, second, third] = [1, 2, 3].map(NodeId::new);
        for (node, id, data) in [
            (first, both, &both_data),
            (second, both, &both_data),
            (first, one, &one_data),
            (third, one, &one_data),
        ] {
            script.only(node).put(id, data.clone()).await.unwrap();
        }
        vanish(third);
        let (sizes, took) = script.time(script.chunks.confirm(vec![both])).await;
        assert_eq!(sizes.unwrap(), [Some(1_000)]);
        assert!(took < SOON, "{took:?}");

        // Sending it again would help, because two homes can take it.
        let sizes = script.chunks.confirm(vec![both, one]).await;
        assert_eq!(sizes.unwrap(), [Some(1_000), None]);
        script.chunks.put(one, one_data).await.unwrap();
        let sizes = script.chunks.confirm(vec![both, one]).await;
        assert_eq!(sizes.unwrap(), [Some(1_000), Some(1_000)]);

        // Now it would not, and the chunks may be safe.
        vanish(second);
        assert_unavailable(script.chunks.confirm(vec![both, one]).await);
    });
}

#[test]
fn a_caller_with_an_old_map_turns_to_the_new_homes_at_once() {
    play(3, async |script| {
        script.tell_nodes(&map_of(2, 1..=NODES));
        let old = script.map.current();
        let is_moved = |id| {
            let new = map_of(2, 1..=NODES).nodes;
            sorted(&rank(id, &old.nodes)[..3]) != sorted(&rank(id, &new)[..3])
        };
        let mut chunks = (0..).map(|seed| data(1_000, seed));
        let (id, data) = chunks.find(|(id, _)| is_moved(*id)).unwrap();

        let (stored, took) = script.time(script.chunks.put(id, data)).await;
        stored.unwrap();
        assert!(took < SOON, "{took:?}");
        assert_eq!(script.map.current().epoch, Epoch::new(2));
        script.wait(SOON).await;
        assert_eq!(script.holders(id).await, sorted(script.homes(id)));

        let map = no_map();
        map.learn(map_of(1, 1..=3));
        let behind = ClusterChunks::new(script.env.clone(), map);
        assert_eq!(behind.confirm(vec![id]).await.unwrap(), [Some(1_000)]);
    });
}

#[test]
fn a_map_can_change_twice_during_one_write() {
    play(3, async |script| {
        script.tell_nodes(&map_of(2, 1..=3));
        let changing = async {
            while script.map.current().epoch < Epoch::new(2) {
                script.wait(Duration::from_millis(1)).await;
            }
            script.tell_nodes(&map_of(3, 1..=3));
        };
        let (id, data) = data(1_000, 1);
        let (stored, ()) = tokio::join!(script.chunks.put(id, data), changing);
        stored.unwrap();
        assert_eq!(script.map.current().epoch, Epoch::new(3));
    });
}

#[test]
fn a_node_is_reached_at_its_new_address() {
    play(3, async |script| {
        let (before, chunk) = data(1_000, 1);
        script.chunks.put(before, chunk).await.unwrap();

        let mut map = map_of(2, 1..=3);
        let [moved, machine] = [1, 4].map(NodeId::new);
        map.nodes.get_mut(&moved).unwrap().address = format!("{}:9000", host(machine));
        script.tell_nodes(&map);
        let (id, chunk) = data(1_000, 2);
        script.chunks.put(id, chunk).await.unwrap();
        script.wait(SOON).await;
        assert_eq!(script.holders(id).await, [2, 3, 4].map(NodeId::new));
    });
}
