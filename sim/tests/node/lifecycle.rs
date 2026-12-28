use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    sync::Arc,
    time::Duration,
};

use http_body_util::BodyExt;
use hyper::{Method, StatusCode};
use tokio::sync::Notify;
use turmoil::Sim;
use video_env::sim::Fault;
use video_types::{
    ChunkId, UploadId,
    api::{Health, MissingParts, VideoInfo},
};

use crate::{
    LARGE_PART, LARGE_VIDEO, LONGEST_DELAY, Machine, NO_LIMIT, NODES, PART, builder,
    client::{Client, commit, mp4, original, request},
    config, create_data_dir, file, machines, start_nodes,
};

/// Raft waits longer than this before it elects a leader that nobody asked for.
const SHORTER_THAN_AN_ELECTION: Duration = Duration::from_millis(500);
/// How many messages wait for a reader. The other nodes connect at once, and need one each.
const TINY_BUFFERS: usize = 4;

#[test]
fn a_power_cut_loses_nothing_that_was_acknowledged() {
    let mut builder = builder(1);
    builder.fs().block_size(512);
    let mut sim = builder.build();
    start_nodes(&mut sim, NO_LIMIT, PART);
    let before = Rc::new(RefCell::new(None::<(VideoInfo, UploadId)>));

    let (client, saved) = (Client::new(), Rc::clone(&before));
    sim.client("before", async move {
        client.ready().await;
        let video = client.upload("Finished", &file(2_500)).await;
        let unfinished = client.open().await.id;
        client.store(unfinished, 0, &file(4_000)[3_000..]).await;
        *saved.borrow_mut() = Some((video, unfinished));
        Ok(())
    });
    sim.run().unwrap();
    for node in NODES {
        sim.crash(node);
    }
    for node in NODES {
        sim.bounce(node);
    }

    let client = Client::new();
    let (video, unfinished) = before.take().unwrap();
    sim.client("after", async move {
        client.ready().await;
        assert_eq!(client.videos().await, std::slice::from_ref(&video));
        assert!(client.get(&original(video.id)).await.body == file(2_500));

        let (first, second) = (&file(4_000)[3_000..], b"second");
        let parts = vec![ChunkId::of(first), ChunkId::of(second)];
        let resume = || commit(unfinished, &mp4("Resumed", parts.clone()));
        let missing: MissingParts = client.send(resume()).await.json();
        assert_eq!(missing.missing, [ChunkId::of(second)]);
        client.store(unfinished, 1, second).await;
        let resumed: VideoInfo = client.send(resume()).await.json();
        let played = client.get(&original(resumed.id)).await.body;
        assert!(played == [first, second].concat());
        Ok(())
    });
    sim.run().unwrap();
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct End {
    time: Duration,
    ok: bool,
}

struct Stoppable {
    machine: Machine,
    stop: Arc<Notify>,
    /// When and how the node ended.
    ended: Rc<Cell<Option<End>>>,
}

/// Runs nodes that can be told to stop, and may also end by themselves.
fn start_stoppable_nodes(sim: &mut Sim<'_>) -> [Stoppable; 3] {
    let mut number = 0..;
    machines().map(|machine| {
        let node = number.next().unwrap();
        let (stop, ended) = (Arc::new(Notify::new()), Rc::new(Cell::new(None)));
        let (env, stopping, output) = (machine.env.clone(), Arc::clone(&stop), Rc::clone(&ended));
        sim.host(NODES[node], move || {
            let (env, stopping, output) = (env.clone(), Arc::clone(&stopping), Rc::clone(&output));
            async move {
                create_data_dir(&env);
                let shutdown = async move { stopping.notified().await };
                let result =
                    video_node::run(env, config(node, NO_LIMIT, LARGE_PART), shutdown).await;
                output.set(Some(End {
                    time: turmoil::sim_elapsed().unwrap(),
                    ok: result.is_ok(),
                }));
                Ok(())
            }
        });
        Stoppable {
            machine,
            stop,
            ended,
        }
    })
}

/// Finds a node that leads, or one that does not, and runs a test with it and its neighbour.
fn with_a_node<F: Future<Output = ()>>(
    leads: bool,
    test: impl FnOnce(Stoppable, Client, Client) -> F + 'static,
) {
    let mut sim = builder(1).build();
    let nodes = start_stoppable_nodes(&mut sim);
    sim.client("client", async move {
        let client = Client::new();
        client.ready().await;
        let node = (client.leader().await + usize::from(!leads)) % NODES.len();
        let neighbour = Client::of(NODES[(node + 1) % NODES.len()]);
        let chosen = nodes.into_iter().nth(node).unwrap();
        test(chosen, Client::of(NODES[node]), neighbour).await;
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn an_idle_node_stops_at_once_and_a_leader_hands_over_first() {
    for leads in [false, true] {
        with_a_node(leads, async move |node, client, neighbour| {
            client.upload("Video", b"data").await;
            let start = turmoil::sim_elapsed().unwrap();
            node.stop.notify_one();
            let open = || request(Method::POST, "/v1/uploads", "");
            while neighbour.send(open()).await.status != StatusCode::CREATED {
                neighbour.env.clock.sleep(LONGEST_DELAY).await;
            }
            let waited = turmoil::sim_elapsed().unwrap() - start;
            assert!(waited < SHORTER_THAN_AN_ELECTION, "{leads}: {waited:?}");

            neighbour.wait(1).await;
            let end = node.ended.get().unwrap();
            let stopping = end.time - start;
            assert!(end.ok && stopping < SHORTER_THAN_AN_ELECTION, "{end:?}");
            assert!(!client.can_connect().await);
        });
    }
}

#[test]
fn open_streams_on_both_ports_share_10_seconds_to_finish() {
    let mut sim = builder(1).tcp_capacity(TINY_BUFFERS).build();
    let [node, ..] = start_stoppable_nodes(&mut sim);
    let client = Client::new();
    sim.client("client", async move {
        client.ready().await;
        let data = file(LARGE_VIDEO);
        let video = client.upload("Video", &data).await;
        let (whole, admin) = (
            request(Method::GET, &original(video.id), ""),
            client.admin(),
        );
        let mut slow = Vec::new();
        let mut never_read = Vec::new();
        for port in [&client, &admin] {
            slow.push(port.start(whole.clone()).await);
            never_read.push(port.start(whole.clone()).await);
        }

        let start = turmoil::sim_elapsed().unwrap();
        node.stop.notify_one();
        client.wait(5).await;
        assert!(!client.can_connect().await && !admin.can_connect().await);
        for slow in slow {
            assert!(slow.collect().await.unwrap().to_bytes() == data);
        }
        assert_eq!(node.ended.get(), None);
        client.wait(10).await;
        let end = node.ended.get().unwrap();
        assert!(end.ok);
        assert_eq!((end.time - start).as_secs(), 10);
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn a_stream_reads_only_a_little_ahead_of_its_client() {
    let mut sim = builder(1).tcp_capacity(TINY_BUFFERS).build();
    let machines = start_nodes(&mut sim, NO_LIMIT, LARGE_PART);
    let client = Client::new();
    sim.client("client", async move {
        client.ready().await;
        let data = file(LARGE_VIDEO);
        let video = client.upload("Video", &data).await;
        let playing = client.start(request(Method::GET, &original(video.id), ""));
        let mut response = playing.await;
        client.wait(1).await;
        // Any chunk that it has not read by now is out of reach.
        for machine in &machines {
            machine.disk.break_after(0, Fault::Stop);
        }
        let mut received = Vec::new();
        // turmoil loses the end of a connection if the client's buffer is full when it comes, so
        // this does not wait for it.
        let limit = Duration::from_secs(1);
        while let Ok(Some(Ok(frame))) = client.env.timeout(limit, response.frame()).await {
            received.extend(frame.into_data().unwrap());
        }
        assert!(received.len() < LARGE_VIDEO, "it had read all of the video");
        assert!(!received.is_empty() && data.starts_with(&received));
        assert!(machines.iter().any(|machine| machine.disk.repair()));
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn a_node_stops_once_it_cannot_save_metadata_and_the_others_go_on() {
    with_a_node(true, async |node, client, neighbour| {
        client.open().await;
        assert_eq!(node.ended.get(), None);
        node.machine.disk.break_after(0, Fault::FailOnce);
        let open = request(Method::POST, "/v1/uploads", "");
        let answer = client.start(open).await;
        assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
        client.wait(1).await;
        assert!(matches!(node.ended.get(), Some(End { ok: false, .. })));

        neighbour.wait(6).await;
        neighbour.upload("Video", b"data").await;
        let status = neighbour.cluster().await;
        let silent = |health| health == Health::NotResponding;
        let silent = status.nodes.iter().filter(|node| silent(node.health));
        assert_eq!(silent.count(), 1);
    });
}
