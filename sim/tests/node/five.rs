//! Five whole nodes, of which three keep metadata, and a sixth that is only a gateway.

use std::{cell::Cell, future::pending, net::Ipv4Addr, rc::Rc, sync::Arc, time::Duration};

use hyper::{Method, StatusCode};
use reel_rpc::{KnownMap, RemoteChunks};
use reel_types::{
    ChunkId, NodeChunks, NodeId,
    api::{ClusterStatus, Health, VideoList},
};
use reeld::{Config, SilenceLimits};

use crate::{
    Machine, NO_LIMIT, NODES, PART, builder,
    client::{Client, original, request},
    config, create_data_dir, file,
};

const WITHOUT_METADATA: [&str; 2] = ["node-4", "node-5"];
const GATEWAY: &str = "gateway";
const LOST: &str = WITHOUT_METADATA[1];
const POLL: Duration = Duration::from_millis(100);
const LIMIT: Duration = Duration::from_secs(40);

fn silence() -> SilenceLimits {
    SilenceLimits::new(Duration::from_secs(5), Duration::from_secs(10)).unwrap()
}

/// `node` counts from zero.
fn config_of(node: usize) -> Config {
    let mut config = config(node, NO_LIMIT, PART);
    let storage = config.storage.as_mut().unwrap();
    storage.silence = silence();
    storage.address = Some(format!("node-{}:9000", node + 1));
    config
}

fn gateway_config() -> Config {
    Config {
        listen: (Ipv4Addr::UNSPECIFIED, 8080).into(),
        storage: None,
        ..config_of(0)
    }
}

impl Client {
    async fn until(&self, goal: &str, is_true: impl Fn(&ClusterStatus) -> bool) -> ClusterStatus {
        let waiting = async {
            loop {
                if self.can_connect().await {
                    let status = self.cluster().await;
                    if is_true(&status) {
                        return status;
                    }
                }
                self.env.clock.sleep(POLL).await;
            }
        };
        let waited = self.env.timeout(LIMIT, waiting).await;
        waited.unwrap_or_else(|_| panic!("waited too long until {goal}"))
    }
}

/// Waits until at least three of these nodes have each chunk of the file.
async fn until_three_have(client: &Client, hosts: &[&str], data: &[u8]) {
    let env = &client.env;
    let ids: Vec<_> = data.chunks(PART as usize).map(ChunkId::of).collect();
    let remotes = hosts.iter().map(|host| {
        let map = Arc::new(KnownMap::new(env.clone()));
        RemoteChunks::new(env.clone(), &format!("{host}:9000"), map).unwrap()
    });
    let remotes: Vec<_> = remotes.collect();
    let waiting = async {
        loop {
            let mut copies = vec![0; ids.len()];
            for remote in &remotes {
                let stored = remote.have(ids.clone()).await.unwrap();
                for (copies, is_here) in copies.iter_mut().zip(stored) {
                    *copies += usize::from(is_here);
                }
            }
            if copies.iter().all(|copies| *copies >= 3) {
                return;
            }
            env.clock.sleep(POLL).await;
        }
    };
    let waited = env.timeout(LIMIT, waiting).await;
    waited.unwrap_or_else(|_| panic!("some chunks still lack a copy"));
}

fn healths(status: &ClusterStatus) -> Vec<Health> {
    status.nodes.iter().map(|node| node.health).collect()
}

#[test]
fn five_nodes_and_a_gateway_share_videos_and_notice_a_lost_node() {
    let mut sim = builder(1).build();
    let nodes = [NODES[0], NODES[1], NODES[2], WITHOUT_METADATA[0], LOST];
    for (node, host) in nodes.into_iter().enumerate() {
        let env = Machine::new(101 + node as u64).env;
        sim.host(host, move || {
            let env = env.clone();
            async move {
                create_data_dir(&env);
                Ok(reeld::run(env, config_of(node), pending()).await?)
            }
        });
    }
    let env = Machine::new(201).env;
    sim.host(GATEWAY, move || {
        let env = env.clone();
        async move { Ok(reeld::run(env, gateway_config(), pending()).await?) }
    });

    let (is_lost, returns) = (Rc::new(Cell::new(false)), Rc::new(Cell::new(false)));
    let (losing, returning) = (Rc::clone(&is_lost), Rc::clone(&returns));
    sim.client("client", async move {
        let [through_4, _] = WITHOUT_METADATA.map(Client::of);
        let gateway = Client::of(GATEWAY);
        let all_respond = |status: &ClusterStatus| healths(status) == [Health::Responding; 5];
        let status = gateway.until("all nodes respond", all_respond).await;
        assert_eq!(status.epoch.get(), 5);
        assert_eq!(status.nodes[4].address, "node-5:9000");
        through_4.wait(2).await;

        let video = through_4.upload("Kept", &file(3_500)).await;
        let doomed = gateway.upload("Deleted", &file(1_500)).await;
        for host in nodes.into_iter().chain([GATEWAY]) {
            let client = Client::of(host);
            assert_eq!(client.videos().await.len(), 2, "{host}");
            assert!(client.get(&original(video.id)).await.body == file(3_500));
        }
        let path = format!("/v1/videos/{}", doomed.id);
        let first = Client::new();
        let deleted = first.send(request(Method::DELETE, &path, "")).await;
        assert_eq!(deleted.status, StatusCode::NO_CONTENT);
        through_4.wait(2).await;
        for client in [&through_4, &gateway] {
            let answer = client.get(&original(doomed.id)).await;
            assert_eq!(answer.status, StatusCode::NOT_FOUND);
            let list: VideoList = client.get("/v1/videos").await.json();
            assert_eq!(list.videos, std::slice::from_ref(&video));
        }

        losing.set(true);
        let is_health = |health| move |status: &ClusterStatus| healths(status)[4] == health;
        let suspected = is_health(Health::NotResponding);
        let status = gateway.until("the node is suspected", suspected).await;
        assert_eq!(status.epoch.get(), 5);
        let down = is_health(Health::Down);
        let status = through_4.until("the node is Down", down).await;
        assert_eq!(status.epoch.get(), 6);
        assert_eq!(healths(&status)[..4], [Health::Responding; 4]);
        through_4.wait(2).await;
        until_three_have(&gateway, &nodes[..4], &file(3_500)).await;
        let later = through_4.upload("Later", &file(2_500)).await;
        for client in [&through_4, &gateway] {
            assert!(client.get(&original(video.id)).await.body == file(3_500));
            assert!(client.get(&original(later.id)).await.body == file(2_500));
        }

        returning.set(true);
        let status = gateway.until("the node is back", all_respond).await;
        assert_eq!(status.epoch.get(), 7);
        assert_eq!(status.nodes[4].id, NodeId::new(5));
        let back = Client::of(LOST);
        back.wait(2).await;
        assert!(back.get(&original(video.id)).await.body == file(3_500));
        assert!(back.get(&original(later.id)).await.body == file(2_500));
        Ok(())
    });
    while !sim.step().unwrap() {
        if is_lost.take() {
            sim.crash(LOST);
        }
        if returns.take() {
            sim.bounce(LOST);
        }
    }
}
