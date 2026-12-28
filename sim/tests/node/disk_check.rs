//! The disk check runs in the real `video-node`, at its real pace.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    future::pending,
    path::Path,
    rc::Rc,
    time::Duration,
};

use video_env::Env;
use video_placement::rank;
use video_types::{ChunkId, CommandSet, FailureDomain, InstanceId, Node, NodeId, NodeState};

use crate::{
    DATA_DIR, Machine, NO_LIMIT, NODES, PART, builder, chunk_path,
    client::{Client, original},
    config, create_data_dir,
};

const HOSTS: [&str; 4] = [NODES[0], NODES[1], NODES[2], "node-4"];
/// The first keeps metadata and the second does not.
const DAMAGED: [usize; 2] = [1, 3];
const HOUR: Duration = Duration::from_secs(60 * 60);

/// What happens on a machine before `video-node` starts on it again.
#[derive(Debug, Clone, Copy)]
enum Before {
    Damage,
    Look,
}

/// A video of one part, which belongs on both of the nodes that get damaged.
fn video() -> Vec<u8> {
    let node = |id: u64| Node {
        instance_id: InstanceId::from_bytes([0; 16]),
        address: String::new(),
        capacity: NO_LIMIT,
        failure_domain: FailureDomain::new(format!("node-{id}")),
        state: NodeState::Up,
        commands: CommandSet::NEWEST,
    };
    let nodes: BTreeMap<_, _> = (1..=4).map(|id| (NodeId::new(id), node(id))).collect();
    let mut videos = (0..=255).map(|byte| vec![byte; PART as usize]);
    let belongs_on_both = |video: &Vec<u8>| {
        let homes: BTreeSet<_> = rank(ChunkId::of(video), &nodes)
            .into_iter()
            .take(3)
            .collect();
        DAMAGED
            .iter()
            .all(|node| homes.contains(&NodeId::new(*node as u64 + 1)))
    };
    videos.find(belongs_on_both).unwrap()
}

fn read(env: &Env, path: &Path) -> Vec<u8> {
    let file = env.disk.open(path).unwrap();
    let mut data = vec![0; file.size().unwrap() as usize];
    file.read_at(0, &mut data).unwrap();
    data
}

fn damage(env: &Env, good: &[u8]) {
    let path = chunk_path(ChunkId::of(good));
    let file = env.disk.open_or_create(&path).unwrap();
    file.write_at(500, &[good[500] ^ 1]).unwrap();
    file.sync().unwrap();
}

fn look(env: &Env, good: &[u8]) {
    let id = ChunkId::of(good);
    assert!(read(env, &chunk_path(id)) == good);
    let bad = Path::new(DATA_DIR).join("bad").join(id.to_string());
    let kept = read(env, &bad);
    assert_eq!(kept.len(), good.len());
    assert_ne!(ChunkId::of(&kept), id);
}

/// Nobody plays the video in between.
#[test]
fn a_damaged_chunk_is_replaced_within_an_hour_if_there_are_few() {
    // Every message takes at least one step, and there is an hour to get through.
    let mut sim = builder(1)
        .tick_duration(Duration::from_millis(100))
        .simulation_duration(HOUR * 2)
        .build();
    let data = video();
    let acts = Rc::new(RefCell::new(BTreeMap::new()));
    let looked = Rc::new(Cell::new(0));
    for (node, host) in HOSTS.into_iter().enumerate() {
        let env = Machine::new(101 + node as u64).env;
        let (acts, looked, good) = (Rc::clone(&acts), Rc::clone(&looked), data.clone());
        sim.host(host, move || {
            let (env, good, looked) = (env.clone(), good.clone(), Rc::clone(&looked));
            let before = acts.borrow_mut().remove(&node);
            let mut config = config(node, NO_LIMIT, PART);
            config.storage.as_mut().unwrap().address = Some(format!("{host}:9000"));
            async move {
                create_data_dir(&env);
                match before {
                    None => {}
                    Some(Before::Damage) => damage(&env, &good),
                    Some(Before::Look) => {
                        look(&env, &good);
                        looked.set(looked.get() + 1);
                    }
                }
                Ok(video_node::run(env, config, pending()).await?)
            }
        });
    }
    let restart = Rc::new(Cell::new(None));
    let restarting = Rc::clone(&restart);
    sim.client("client", async move {
        let client = Client::new();
        while !client.can_connect().await || client.cluster().await.nodes.len() < HOSTS.len() {
            client.wait(1).await;
        }
        client.wait(2).await;
        let video = client.upload("Talk", &data).await;
        client.wait(60).await;
        restarting.set(Some(Before::Damage));
        // A node checks a chunk every hour, and a round of repair comes every 30 seconds.
        client.wait(HOUR.as_secs() + 60).await;
        let status = client.cluster().await;
        assert_eq!(status.missing.copies, 0);
        for node in DAMAGED {
            let last = status.nodes[node].last_check_in.unwrap();
            assert_eq!((last.chunks, last.recent_reads), (1, 0));
            assert!(last.missing.is_some());
        }

        restarting.set(Some(Before::Look));
        client.wait(60).await;
        assert!(client.get(&original(video.id)).await.body == data);
        Ok(())
    });
    while !sim.step().unwrap() {
        if let Some(next) = restart.take() {
            for node in DAMAGED {
                acts.borrow_mut().insert(node, next);
                sim.crash(HOSTS[node]);
                sim.bounce(HOSTS[node]);
            }
        }
    }
    assert_eq!(looked.get(), DAMAGED.len());
}
