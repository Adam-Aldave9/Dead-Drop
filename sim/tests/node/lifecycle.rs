use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    sync::Arc,
    time::Duration,
};

use http_body_util::BodyExt;
use hyper::{Method, StatusCode};
use reel_env::{
    Env,
    sim::{Fault, SimDisk},
};
use reel_types::{
    ChunkId, UploadId,
    api::{MissingParts, VideoInfo, VideoList},
};
use tokio::sync::Notify;

use crate::{
    LARGE_PART, LARGE_VIDEO, PART,
    client::{Client, commit, mp4, original, request},
    config, create_data_dir, file, start_node,
};

const NO_LIMIT: u64 = u64::MAX;

#[test]
fn a_power_cut_loses_nothing_that_was_acknowledged() {
    let mut builder = reel_sim::builder(1);
    builder.fs().block_size(512);
    let mut sim = builder.build();
    start_node(&mut sim, SimDisk::new(), NO_LIMIT, PART);
    let before = Rc::new(RefCell::new(None::<(VideoInfo, UploadId)>));

    let (client, saved) = (Client::new(), Rc::clone(&before));
    sim.client("before", async move {
        let video = client.upload("Finished", &file(2_500)).await;
        let unfinished = client.open().await.id;
        client.store(unfinished, 0, &file(4_000)[3_000..]).await;
        *saved.borrow_mut() = Some((video, unfinished));
        Ok(())
    });
    sim.run().unwrap();
    sim.crash("node");
    sim.bounce("node");

    let client = Client::new();
    let (video, unfinished) = before.take().unwrap();
    sim.client("after", async move {
        let list: VideoList = client.get("/v1/videos").await.json();
        assert_eq!(list.videos, std::slice::from_ref(&video));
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

/// Runs a node that can be told to stop, and notes when and how it ended.
fn start_stoppable_node(
    sim: &mut turmoil::Sim<'_>,
    disk: SimDisk,
) -> (Arc<Notify>, Rc<Cell<Option<End>>>) {
    let stop = Arc::new(Notify::new());
    let ended = Rc::new(Cell::new(None));
    let env = Env::simulated(1, disk);
    let (stopping, output) = (Arc::clone(&stop), Rc::clone(&ended));
    sim.host("node", move || {
        let (env, stopping, output) = (env.clone(), Arc::clone(&stopping), Rc::clone(&output));
        async move {
            create_data_dir(&env);
            let shutdown = async move { stopping.notified().await };
            let result = reeld::run(env, config(NO_LIMIT, LARGE_PART), shutdown).await;
            output.set(Some(End {
                time: turmoil::sim_elapsed().unwrap(),
                ok: result.is_ok(),
            }));
            Ok(())
        }
    });
    (stop, ended)
}

#[test]
fn an_idle_node_stops_at_once() {
    let mut sim = reel_sim::builder(1).build();
    let (stop, ended) = start_stoppable_node(&mut sim, SimDisk::new());
    let client = Client::new();
    sim.client("client", async move {
        client.upload("Video", b"data").await;
        let start = turmoil::sim_elapsed().unwrap();
        stop.notify_one();
        client.wait(1).await;
        let end = ended.get().unwrap();
        assert!(end.ok && end.time - start < Duration::from_millis(100));
        assert!(!client.can_connect().await);
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn open_streams_get_10_seconds_to_finish() {
    let mut sim = reel_sim::builder(1)
        .tcp_capacity(2)
        .simulation_duration(Duration::from_secs(60))
        .build();
    let (stop, ended) = start_stoppable_node(&mut sim, SimDisk::new());
    let client = Client::new();
    sim.client("client", async move {
        let data = file(LARGE_VIDEO);
        let video = client.upload("Video", &data).await;
        let play = || client.start(request(Method::GET, &original(video.id), ""));
        let slow = play().await;
        let _never_read = play().await;

        let start = turmoil::sim_elapsed().unwrap();
        stop.notify_one();
        client.wait(5).await;
        assert!(!client.can_connect().await);
        assert!(slow.collect().await.unwrap().to_bytes() == data);
        assert_eq!(ended.get(), None);
        client.wait(10).await;
        let end = ended.get().unwrap();
        assert!(end.ok);
        assert_eq!((end.time - start).as_secs(), 10);
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn a_stream_reads_a_chunk_only_when_the_client_wants_it() {
    let mut sim = reel_sim::builder(1).tcp_capacity(2).build();
    let disk = SimDisk::new();
    start_node(&mut sim, disk.clone(), NO_LIMIT, LARGE_PART);
    let client = Client::new();
    sim.client("client", async move {
        let video = client.upload("Video", &file(LARGE_VIDEO)).await;
        let playing = client.start(request(Method::GET, &original(video.id), ""));
        let response = playing.await;
        client.wait(1).await;
        // Any chunk that it has not read by now is out of reach.
        disk.break_after(0, Fault::Stop);
        assert!(response.collect().await.is_err());
        assert!(disk.repair());
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn a_node_stops_once_it_cannot_save_metadata() {
    let mut sim = reel_sim::builder(1).build();
    let disk = SimDisk::new();
    let (_stop, ended) = start_stoppable_node(&mut sim, disk.clone());
    let client = Client::new();
    sim.client("client", async move {
        client.open().await;
        assert_eq!(ended.get(), None);
        disk.break_after(0, Fault::FailOnce);
        let open = request(Method::POST, "/v1/uploads", "");
        let answer = client.start(open).await;
        assert_eq!(answer.status(), StatusCode::INTERNAL_SERVER_ERROR);
        client.wait(1).await;
        assert!(matches!(ended.get(), Some(End { ok: false, .. })));
        Ok(())
    });
    sim.run().unwrap();
}
