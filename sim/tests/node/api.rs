use std::{future::pending, ops::Range, sync::Arc, time::Duration};

use http_body_util::BodyExt;
use hyper::{Method, StatusCode};
use proptest::{collection::vec, prelude::*};
use tokio::{sync::Notify, task::JoinSet};
use turmoil::Sim;
use video_types::{
    AudioFormat, ChunkId, FileKind, ImageFormat, MAX_CHUNKS, UploadId, VideoFormat,
    api::{CommitUpload, Health, MissingParts, OpenedUpload, VideoInfo},
};

use crate::{
    ADMIN_PORT, LARGE_PART, LARGE_VIDEO, Machine, NO_LIMIT, NODES, PART, builder, chunk_path,
    client::{Client, commit, download, mp4, original, part, request, with},
    config, create_data_dir, file, machines, start_nodes,
};

const TWELVE_HOURS: Duration = Duration::from_secs(12 * 60 * 60);

/// Runs a client against nodes with parts of [`PART`] bytes.
fn with_nodes<F: Future<Output = ()> + 'static>(
    capacity: u64,
    test: impl FnOnce(Client) -> F + 'static,
) {
    let mut sim = builder(1).build();
    start_nodes(&mut sim, capacity, PART);
    run(sim, test);
}

fn run<F: Future<Output = ()> + 'static>(
    mut sim: Sim<'_>,
    test: impl FnOnce(Client) -> F + 'static,
) {
    sim.client("client", async {
        let client = Client::new();
        client.ready().await;
        test(client).await;
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn an_uploaded_video_can_be_listed_and_played() {
    with_nodes(NO_LIMIT, |client| async move {
        assert_eq!(client.videos().await, []);

        let before = client.env.clock.now();
        let upload = client.open().await;
        assert_eq!(upload.part_size, PART);
        let lifetime = upload.deadline.as_millis() - before.as_millis();
        assert_eq!(lifetime / 1_000, TWELVE_HOURS.as_secs());

        let data = file(2_500);
        let first = client.upload("First", &data).await;
        client.wait(1).await;
        let second = client.upload("Größe \"2\"", &data[..PART as usize]).await;
        assert_eq!((first.title.as_str(), first.size), ("First", 2_500));
        assert_eq!((&*second.title, second.size), ("Größe \"2\"", 1_000));
        assert!(first.created_at >= before && second.created_at > first.created_at);

        assert_eq!(client.videos().await, [second.clone(), first.clone()]);
        let shown = client.get(&format!("/v1/videos/{}", first.id)).await;
        assert_eq!(shown.json::<VideoInfo>(), first);

        let whole = client.get(&original(first.id)).await;
        assert_eq!(whole.status, StatusCode::OK);
        assert!(whole.body == data);
        assert_eq!(whole.header("content-length"), Some("2500"));
        assert_eq!(whole.header("content-type"), Some("video/mp4"));
        assert_eq!(whole.header("accept-ranges"), Some("bytes"));
        assert_eq!(whole.header("x-content-type-options"), Some("nosniff"));
        assert_eq!(whole.header("content-range"), None);

        let head = request(Method::HEAD, &original(first.id), "");
        let head = client.send(with(head, "range", "bytes=0-9")).await;
        assert_eq!(head.status, StatusCode::OK);
        assert_eq!(head.header("content-length"), Some("2500"));
        assert!(head.body.is_empty());

        let saved = client.get(&download(second.id)).await;
        assert_eq!(saved.status, StatusCode::OK);
        assert!(saved.body == data[..PART as usize]);
        assert_eq!(
            saved.header("content-disposition"),
            Some(
                "attachment; filename=\"Gr__e _2_.mp4\"; \
                 filename*=UTF-8''Gr%C3%B6%C3%9Fe%20_2_.mp4"
            )
        );
    });
}

#[test]
fn only_known_video_types_are_sent_as_such() {
    with_nodes(NO_LIMIT, |client| async move {
        for (claimed, sent) in [
            ("video/webm", "video/webm"),
            ("Video/MP4; codecs=\"avc1\"", "video/mp4"),
            ("text/html", "application/octet-stream"),
            ("video/mp4x", "application/octet-stream"),
            ("line\nbreak", "application/octet-stream"),
        ] {
            let upload = client.open().await;
            let parts = vec![client.store(upload.id, 0, b"data").await];
            let committing = CommitUpload {
                title: "Video".into(),
                name: "video.mp4".into(),
                media_type: claimed.into(),
                parts,
            };
            let video: VideoInfo = client.send(commit(upload.id, &committing)).await.json();
            let answer = client.get(&original(video.id)).await;
            assert_eq!(answer.header("content-type"), Some(sent));
            assert_eq!(answer.header("x-content-type-options"), Some("nosniff"));
        }
    });
}

#[test]
fn any_gateway_tells_by_the_first_bytes_what_a_file_is() {
    const FILM: &[u8] = b"\0\0\0\x10ftypisom\0\0\0\0";
    with_nodes(NO_LIMIT, |_| async move {
        let later = [&file(PART as usize), FILM].concat();
        for (data, declared, kind) in [
            (FILM, "text/html", FileKind::Video(VideoFormat::Mp4)),
            (FILM, "audio/mp4", FileKind::Audio(AudioFormat::M4a)),
            (
                b"\x89PNG\r\n\x1a\n",
                "video/mp4",
                FileKind::Image(ImageFormat::Png),
            ),
            (b"<html>", "video/mp4", FileKind::Other),
            (&later, "video/mp4", FileKind::Other),
            (b"", "video/mp4", FileKind::Other),
        ] {
            for gateway in NODES {
                let client = Client::of(gateway);
                let upload = client.open().await;
                let mut parts = Vec::new();
                for (number, data) in data.chunks(PART as usize).enumerate() {
                    parts.push(client.store(upload.id, number, data).await);
                }
                let committing = CommitUpload {
                    title: "Holidays".into(),
                    name: "IMG 1.tar.gz".into(),
                    media_type: declared.into(),
                    parts,
                };
                let saved: VideoInfo = client.send(commit(upload.id, &committing)).await.json();
                assert_eq!(saved.kind, kind, "{declared} on {gateway}");
                assert_eq!(
                    (&*saved.title, &*saved.name, &*saved.media_type),
                    ("Holidays", "IMG 1.tar.gz", declared)
                );
                let shown = client.get(&format!("/v1/videos/{}", saved.id)).await;
                assert_eq!(shown.json::<VideoInfo>(), saved);
            }
        }
    });
}

#[test]
fn a_repeated_request_is_applied_once() {
    with_nodes(NO_LIMIT, |client| async move {
        let open_key = "0123456789abcdef0123456789abcdef";
        let commit_key = "ffffffffffffffffffffffffffffffff";
        let keyed = |request, key| client.send(with(request, "idempotency-key", key));
        let open = || request(Method::POST, "/v1/uploads", "");

        let upload: OpenedUpload = keyed(open(), open_key).await.json();
        assert_eq!(keyed(open(), open_key).await.json::<OpenedUpload>(), upload);
        assert_ne!(client.open().await.id, upload.id);

        let hash = client.store(upload.id, 0, b"data").await;
        client.store(upload.id, 0, b"data").await;
        let commit = || commit(upload.id, &mp4("Video", vec![hash]));
        let video: VideoInfo = keyed(commit(), commit_key).await.json();
        assert_eq!(keyed(commit(), commit_key).await.json::<VideoInfo>(), video);
        assert_eq!(client.send(commit()).await.json::<VideoInfo>(), video);
        assert_eq!(client.videos().await, [video]);

        keyed(commit(), open_key).await.assert_refused(422);
        keyed(open(), commit_key).await.assert_refused(422);
        keyed(open(), "not-a-key").await.assert_refused(400);
        keyed(commit(), "not-a-key").await.assert_refused(400);
    });
}

#[test]
fn a_deleted_video_is_gone_and_stays_gone() {
    with_nodes(NO_LIMIT, |client| async move {
        let kept = client.upload("Kept", b"data").await;
        let upload = client.open().await.id;
        let hash = client.store(upload, 0, b"data").await;
        let commit = || commit(upload, &mp4("Deleted", vec![hash]));
        let video: VideoInfo = client.send(commit()).await.json();
        let path = format!("/v1/videos/{}", video.id);
        let delete = || request(Method::DELETE, &path, "");
        let key = "0123456789abcdef0123456789abcdef";
        let keyed = || with(delete(), "idempotency-key", key);

        let admin = client.admin();
        for _ in 0..2 {
            let answer = admin.send(keyed()).await;
            assert_eq!(answer.status, StatusCode::NO_CONTENT);
            assert!(answer.body.is_empty());
        }
        assert_eq!(client.videos().await, std::slice::from_ref(&kept));
        client.get(&path).await.assert_refused(404);
        client.get(&original(video.id)).await.assert_refused(404);
        client.get(&download(video.id)).await.assert_refused(404);
        admin.send(delete()).await.assert_refused(404);
        assert_eq!(client.get(&original(kept.id)).await.body, "data");

        // Not 404, or `video put` would take the upload for an expired one and start over.
        client.send(commit()).await.assert_refused(410);
        let other = request(Method::DELETE, &format!("/v1/videos/{}", kept.id), "");
        let reused = admin.send(with(other, "idempotency-key", key)).await;
        reused.assert_refused(422);
        assert_eq!(client.get(&original(kept.id)).await.body, "data");
    });
}

#[test]
fn every_node_shows_the_whole_cluster() {
    with_nodes(1_000_000, |client| async move {
        let video = client.upload("Video", &file(2_500)).await;
        client.wait(2).await;
        let leader = client.leader().await;
        for node in NODES {
            let client = Client::of(node);
            assert!(client.get(&original(video.id)).await.body == file(2_500));
            let status = client.cluster().await;
            assert_eq!(status.leader.unwrap().get() as usize, leader + 1);
            for (node, name) in status.nodes.iter().zip(NODES) {
                assert_eq!(node.address, format!("{name}:9000"));
                assert_eq!(node.health, Health::Responding);
                let last = node.last_check_in.unwrap();
                assert_eq!((last.chunks, last.bytes), (3, 2_500));
            }
            let gateway = format!("http://{node}:{ADMIN_PORT}").parse().unwrap();
            let shown = video_cli::cluster_status(client.env.clone(), gateway).await;
            assert_eq!(shown.unwrap().nodes.len(), NODES.len());
        }
    });
}

#[test]
fn a_commit_names_each_missing_part_once() {
    with_nodes(NO_LIMIT, |client| async move {
        let data = file(2_500);
        let parts: Vec<_> = data.chunks(PART as usize).collect();
        let hash = |number: usize| ChunkId::of(parts[number]);
        let upload = client.open().await;
        client.store(upload.id, 1, parts[1]).await;

        let all = mp4("Video", vec![hash(0), hash(1), hash(0), hash(2)]);
        let answer = client.send(commit(upload.id, &all)).await;
        assert_eq!(answer.status, StatusCode::CONFLICT);
        let missing = answer.json::<MissingParts>().missing;
        assert_eq!(missing, [hash(0), hash(2)]);

        client.store(upload.id, 0, parts[0]).await;
        client.store(upload.id, 3, parts[2]).await;
        let video: VideoInfo = client.send(commit(upload.id, &all)).await.json();
        assert_eq!(video.size, 3_500);
        let played = client.get(&original(video.id)).await.body;
        assert!(played == [parts[0], parts[1], parts[0], parts[2]].concat());
    });
}

#[test]
fn an_empty_file_is_saved_sent_and_deleted_like_any_other() {
    with_nodes(NO_LIMIT, |client| async move {
        let first = client.upload("First", b"").await;
        client.wait(1).await;
        let second = client.upload("Second", b"").await;
        assert_ne!(first.id, second.id);
        assert_eq!((first.size, second.size), (0, 0));
        assert_eq!(client.videos().await, [second.clone(), first.clone()]);

        for path in [original(first.id), download(first.id)] {
            let answer = client.get(&path).await;
            assert_eq!((answer.status, &*answer.body), (StatusCode::OK, &b""[..]));
            assert_eq!(answer.header("content-length"), Some("0"));
            for range in ["bytes=0-", "bytes=0-0", "bytes=-1", "bytes=5-9"] {
                let asked = with(request(Method::GET, &path, ""), "range", range);
                let answer = client.send(asked).await;
                answer.assert_refused(416);
                assert_eq!(answer.header("content-range"), Some("bytes */0"));
            }
        }

        let path = format!("/v1/videos/{}", first.id);
        let delete = request(Method::DELETE, &path, "");
        let deleted = client.admin().send(delete).await;
        assert_eq!(deleted.status, StatusCode::NO_CONTENT);
        assert_eq!(client.videos().await, std::slice::from_ref(&second));
        client.get(&original(first.id)).await.assert_refused(404);
        let other = client.get(&original(second.id)).await;
        assert_eq!((other.status, &*other.body), (StatusCode::OK, &b""[..]));
    });
}

#[test]
fn each_mistake_has_its_own_status() {
    with_nodes(NO_LIMIT, |client| async move {
        let upload = client.open().await.id;
        let unknown = UploadId::from_bytes([7; 16]);
        let full = client.store(upload, 0, &file(PART as usize)).await;
        let short = client.store(upload, 1, b"short").await;
        let missing = ChunkId::of(b"never sent");

        client.get("/").await.assert_refused(404);
        client.get("/v1/uploads").await.assert_refused(405);
        client.get("/v1/videos/short-id").await.assert_refused(400);
        let no_video = format!("/v1/videos/{}", "0".repeat(32));
        client.get(&no_video).await.assert_refused(404);
        let no_video = format!("{no_video}/original");
        client.get(&no_video).await.assert_refused(404);

        let send = |request| client.send(request);
        send(part(unknown, 0, "data")).await.assert_refused(404);
        send(part(upload, 0, "")).await.assert_refused(400);
        send(part(upload, 0, file(PART as usize + 1)))
            .await
            .assert_refused(413);
        send(part(upload, MAX_CHUNKS, "data"))
            .await
            .assert_refused(413);
        client.store(upload, MAX_CHUNKS - 1, b"data").await;

        let commit_parts = |upload, parts| client.send(commit(upload, &mp4("Video", parts)));
        for parts in [vec![full], vec![missing], vec![]] {
            commit_parts(unknown, parts).await.assert_refused(404);
        }
        for parts in [vec![short, full], vec![short, short]] {
            commit_parts(upload, parts).await.assert_refused(422);
        }
        let too_many = vec![full; MAX_CHUNKS + 1];
        commit_parts(upload, too_many).await.assert_refused(413);
        for title in [String::new(), "x".repeat(1_025)] {
            let untitled = mp4(&title, vec![full]);
            send(commit(upload, &untitled)).await.assert_refused(422);
            let nameless = CommitUpload {
                name: title,
                ..mp4("Video", vec![full])
            };
            send(commit(upload, &nameless)).await.assert_refused(422);
        }
        let mut typeless = mp4("Video", vec![full]);
        typeless.media_type.clear();
        send(commit(upload, &typeless)).await.assert_refused(422);

        let path = format!("/v1/uploads/{upload}/commit");
        let not_json = request(Method::POST, &path, "{");
        send(not_json.clone()).await.assert_refused(415);
        send(with(not_json, "content-type", "application/json"))
            .await
            .assert_refused(400);
        assert_eq!(client.videos().await, []);

        let video = client.upload("Video", b"0123456789").await;
        let beyond = request(Method::GET, &original(video.id), "");
        let answer = send(with(beyond, "range", "bytes=10-")).await;
        answer.assert_refused(416);
        assert_eq!(answer.header("content-range"), Some("bytes */10"));
    });
}

#[test]
fn a_part_can_arrive_without_its_length() {
    with_nodes(NO_LIMIT, |client| async move {
        let upload = client.open().await.id;
        for (size, status) in [(PART, "200"), (PART + 1, "413")] {
            let body = format!("{size:x}\r\n{}\r\n0\r\n\r\n", "x".repeat(size as usize));
            let answer = client.store_raw(upload, "transfer-encoding: chunked", &body);
            let answer = answer.await;
            assert!(
                answer.starts_with(&format!("HTTP/1.1 {status} ")),
                "{answer}"
            );
        }
    });
}

#[test]
fn the_largest_file_can_be_committed() {
    with_nodes(NO_LIMIT, |client| async move {
        let upload = client.open().await.id;
        let full = client.store(upload, 0, &file(PART as usize)).await;
        let largest = mp4(&"x".repeat(1_024), vec![full; MAX_CHUNKS]);
        let answer = client.send(commit(upload, &largest)).await;
        assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.body);
        let size = MAX_CHUNKS as u64 * u64::from(PART);
        assert_eq!(answer.json::<VideoInfo>().size, size);
    });
}

#[test]
fn a_full_node_refuses_new_parts_but_still_plays() {
    with_nodes(2_500, |client| async move {
        let data = file(3_000);
        let video = client.upload("Video", &data[..2_000]).await;
        let upload = client.open().await.id;
        let refused = client.send(part(upload, 0, data[2_000..].to_vec())).await;
        refused.assert_refused(507);
        client.store(upload, 0, &data[..1_000]).await;
        client.store(upload, 0, &data[2_500..]).await;
        assert!(client.get(&original(video.id)).await.body == data[..2_000]);
    });
}

#[test]
fn an_upload_expires_after_12_hours() {
    const TEN_MINUTES: Duration = Duration::from_secs(600);
    /// The nodes compare their clocks with readings from up to 10 seconds ago.
    const TIME_TO_COMPARE: u64 = 15;
    let mut sim = builder(1).build();
    let machines = start_nodes(&mut sim, NO_LIMIT, PART);
    run(sim, |client| async move {
        let advance = async |time| {
            for machine in &machines {
                machine.clock.advance(time);
            }
            client.wait(TIME_TO_COMPARE).await;
        };
        let committed = client.open().await.id;
        let forgotten = client.open().await.id;
        advance(TWELVE_HOURS - TEN_MINUTES).await;
        let hash = client.store(forgotten, 0, b"data").await;
        let key = "0123456789abcdef0123456789abcdef";
        let commit_video = |upload| commit(upload, &mp4("Video", vec![hash]));
        let keyed = || with(commit_video(committed), "idempotency-key", key);
        let video: VideoInfo = client.send(keyed()).await.json();

        advance(2 * TEN_MINUTES).await;
        let late = part(forgotten, 0, "data");
        client.send(late).await.assert_refused(404);
        client
            .send(commit_video(forgotten))
            .await
            .assert_refused(404);
        // Its answer may have been lost, so a late repeat must not look like a failure.
        assert_eq!(client.send(keyed()).await.json::<VideoInfo>(), video);
    });
}

#[test]
fn a_part_waits_while_32_others_are_being_read() {
    for (others, waits) in [(31, false), (32, true)] {
        with_nodes(NO_LIMIT, move |client| async move {
            let client = Arc::new(client);
            let upload = client.open().await.id;
            let mut stalled = JoinSet::new();
            for _ in 0..others {
                let client = Arc::clone(&client);
                stalled.spawn(async move {
                    client.store_raw(upload, "content-length: 10", "012").await
                });
            }
            client.wait(1).await;

            let start = client.env.clock.instant();
            client.store(upload, 0, b"data").await;
            let waited = (client.env.clock.instant() - start).as_secs();
            assert_eq!(waited, if waits { 59 } else { 0 });
            for answer in stalled.join_all().await {
                assert!(answer.starts_with("HTTP/1.1 408 "), "{answer}");
            }
        });
    }
}

#[test]
fn a_chunk_that_is_damaged_everywhere_cuts_the_connection() {
    let mut sim = builder(1).tcp_capacity(4).build();
    let data = file(LARGE_VIDEO);
    let good = LARGE_VIDEO / 2;
    let damaged = chunk_path(ChunkId::of(&data[good..][..LARGE_PART as usize]));
    let damage = Arc::new(Notify::new());

    for (node, Machine { env, .. }) in machines().into_iter().enumerate() {
        let (wanted, damaged) = (Arc::clone(&damage), damaged.clone());
        sim.host(NODES[node], move || {
            let (env, wanted, damaged) = (env.clone(), Arc::clone(&wanted), damaged.clone());
            async move {
                create_data_dir(&env);
                let disk = Arc::clone(&env.disk);
                tokio::spawn(async move {
                    wanted.notified().await;
                    let file = disk.open_or_create(&damaged).unwrap();
                    file.write_at(500, b"damage").unwrap();
                });
                Ok(video_node::run(env, config(node, NO_LIMIT, LARGE_PART), pending()).await?)
            }
        });
    }

    run(sim, move |client| async move {
        let video = client.upload("Video", &data).await;
        // The third copy of the last chunks may still be on its way.
        client.wait(1).await;
        damage.notify_waiters();
        client.wait(1).await;

        let whole = request(Method::GET, &original(video.id), "");
        let mut response = client.start(whole.clone()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let mut received = Vec::new();
        let cut = loop {
            match response.frame().await {
                Some(Ok(frame)) => received.extend(frame.into_data().unwrap()),
                Some(Err(_)) => break true,
                None => break false,
            }
        };
        assert!(
            cut,
            "the client took {} bytes for all of it",
            received.len()
        );
        assert!(!received.is_empty() && data[..good].starts_with(&received));

        let range = format!("bytes=0-{}", good - 1);
        let before = client.send(with(whole, "range", &range)).await;
        assert!(before.body == data[..good]);
    });
}

/// Plays each range of a new video, and returns the answers with what they should have been.
fn play(size: usize, part_size: u32, ranges: Vec<Range<usize>>) {
    let mut sim = builder(1).build();
    start_nodes(&mut sim, NO_LIMIT, part_size);
    run(sim, move |client| async move {
        let data = file(size);
        let video = client.upload("Video", &data).await;
        for Range { start, end } in ranges {
            let request = request(Method::GET, &original(video.id), "");
            let range = format!("bytes={start}-{}", end - 1);
            let answer = client.send(with(request, "range", &range)).await;
            assert_eq!(answer.status, StatusCode::PARTIAL_CONTENT);
            assert!(answer.body == data[start..end], "{range}");
            let content_range = format!("bytes {start}-{}/{size}", end - 1);
            assert_eq!(answer.header("content-range"), Some(&*content_range));
            assert_eq!(
                answer.header("content-length"),
                Some(&*(end - start).to_string())
            );
        }
    });
}

fn video_and_ranges() -> impl Strategy<Value = (usize, u32, Vec<Range<usize>>)> {
    (1..3_000_usize, 50..1_000_u32).prop_flat_map(|(size, part_size)| {
        let range = (0..size)
            .prop_flat_map(move |start| (Just(start), start + 1..=size))
            .prop_map(|(start, end)| start..end);
        (Just(size), Just(part_size), vec(range, 1..20))
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(50))]

    #[test]
    fn any_range_matches_the_file((size, part_size, ranges) in video_and_ranges()) {
        play(size, part_size, ranges);
    }
}
