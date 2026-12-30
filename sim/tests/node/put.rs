use std::{
    cell::Cell,
    future::pending,
    mem,
    net::Ipv4Addr,
    path::Path,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use hyper::StatusCode;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use turmoil::{Sim, hold, release, sim_elapsed};
use video_cli::{Progress, PutError, RequestError, Uploaded};
use video_env::{
    Env, Listener,
    sim::{Fault, SimDisk},
};
use video_types::{
    ChunkId, MAX_CHUNKS, Timestamp, UploadId,
    api::{MissingParts, OpenedUpload, StoredPart, VideoInfo},
};

use crate::{
    GATEWAY, NO_LIMIT, NODES, PART, PORT, builder,
    client::{Client, commit, mp4, original},
    file, start_nodes,
    watched::{Exchanges, WatchedNetwork},
};

pub const VIDEO: &str = "/Talk.mp4";
/// Twelve different parts, the last of them short.
const SIZE: usize = 11_500;
const PARTS: usize = 12;
/// How many different moments the kill tests try.
const MOMENTS: u32 = 60;
const POWER_CUT: Duration = Duration::from_secs(3);

/// A machine that runs `video put`.
pub struct Cli {
    pub env: Env,
    pub exchanges: Exchanges,
    gateways: String,
}

impl Cli {
    fn new() -> Self {
        Self::seeded(3, &[GATEWAY])
    }

    pub fn seeded(seed: u64, gateways: &[&str]) -> Self {
        let mut env = Env::simulated(seed, SimDisk::new());
        let exchanges = Exchanges::default();
        env.network = Arc::new(WatchedNetwork {
            network: env.network,
            exchanges: Arc::clone(&exchanges),
        });
        let gateways = gateways.iter().map(|node| format!("http://{node}:{PORT}"));
        Self {
            env,
            exchanges,
            gateways: gateways.collect::<Vec<_>>().join(","),
        }
    }

    fn with_file(data: &[u8]) -> Self {
        let cli = Self::new();
        cli.edit(0, data);
        cli
    }

    pub fn edit(&self, offset: usize, data: &[u8]) {
        edit(&self.env, offset, data);
    }

    pub async fn put(&self) -> Result<VideoInfo, PutError> {
        self.put_and(|_| {}).await
    }

    async fn put_and(
        &self,
        report: impl Fn(Progress<'_>) + Send + Sync + 'static,
    ) -> Result<VideoInfo, PutError> {
        Ok(self.upload_and(report).await?.video)
    }

    async fn upload_and(
        &self,
        report: impl Fn(Progress<'_>) + Send + Sync + 'static,
    ) -> Result<Uploaded, PutError> {
        let gateways = self.gateways.parse().unwrap();
        video_cli::put(self.env.clone(), gateways, Path::new(VIDEO), report).await
    }

    fn count_opened(&self) -> usize {
        let exchanges = self.exchanges.lock().unwrap();
        let answers = exchanges.iter().map(|exchange| exchange.lock().unwrap());
        answers
            .filter(|exchange| matches!(exchange.answer(), Some((201, _))))
            .count()
    }

    /// The parts sent since the last call, in order of their number.
    fn sent(&self) -> Vec<usize> {
        let exchanges = mem::take(&mut *self.exchanges.lock().unwrap());
        let mut parts: Vec<_> = exchanges
            .iter()
            .filter_map(|exchange| part_number(&exchange.lock().unwrap().request))
            .collect();
        parts.sort_unstable();
        parts
    }
}

/// Which part a request sends, if it sends one.
pub fn part_number(request: &str) -> Option<usize> {
    let (_, rest) = request.strip_prefix("PUT ")?.split_once("/parts/")?;
    Some(rest.split_once(' ')?.0.parse().unwrap())
}

fn edit(env: &Env, offset: usize, data: &[u8]) {
    let file = env.disk.open_or_create(Path::new(VIDEO)).unwrap();
    file.write_at(offset as u64, data).unwrap();
}

/// Does something once, at the first progress that matches.
fn once(
    when: impl Fn(&Progress<'_>) -> bool + Send + Sync,
    action: impl Fn() + Send + Sync,
) -> impl Fn(Progress<'_>) + Send + Sync {
    let done = AtomicBool::new(false);
    move |progress| {
        if when(&progress) && !done.swap(true, Ordering::Relaxed) {
            action();
        }
    }
}

fn sent(count: usize) -> impl Fn(&Progress<'_>) -> bool + Send + Sync {
    move |progress| matches!(progress, Progress::Sent { parts, .. } if *parts == count)
}

async fn assert_plays(client: &Client, video: &VideoInfo, data: &[u8]) {
    let played = client.get(&original(video.id)).await;
    assert_eq!(played.status, StatusCode::OK);
    assert!(played.body == data);
}

async fn assert_only_video(client: &Client, video: &VideoInfo, data: &[u8]) {
    assert_eq!(client.videos().await, std::slice::from_ref(video));
    assert_plays(client, video, data).await;
}

/// Asks the node which parts of [`file`] it lacks.
async fn lacking(client: &Client) -> Vec<usize> {
    let data = file(SIZE);
    let mut hashes: Vec<_> = data.chunks(PART as usize).map(ChunkId::of).collect();
    // Without a part that nobody has, this could save a video.
    hashes.push(ChunkId::of(b"never sent"));
    let upload = client.open().await.id;
    let answer = client.send(commit(upload, &mp4("Question", hashes.clone())));
    let missing = answer.await.json::<MissingParts>().missing;
    let numbers = (0..PARTS).filter(|number| missing.contains(&hashes[*number]));
    numbers.collect()
}

fn run(mut sim: Sim<'_>, test: impl Future<Output = ()> + 'static) {
    start_client(&mut sim, test);
    sim.run().unwrap();
}

fn start_client(sim: &mut Sim<'_>, test: impl Future<Output = ()> + 'static) {
    sim.client("client", async {
        test.await;
        Ok(())
    });
}

fn with_nodes(capacity: u64, test: impl Future<Output = ()> + 'static) {
    let mut sim = builder(1).build();
    start_nodes(&mut sim, capacity, PART);
    run(sim, once_ready(test));
}

/// Boxes the test, because every future around it would otherwise double its size.
fn once_ready(test: impl Future<Output = ()> + 'static) -> impl Future<Output = ()> {
    let test = Box::pin(test);
    async {
        Client::new().ready().await;
        test.await;
    }
}

#[test]
fn a_file_becomes_a_video() {
    with_nodes(NO_LIMIT, async {
        let cli = Cli::with_file(&file(SIZE));
        let video = cli.put().await.unwrap();
        assert_eq!(
            (&*video.title, &*video.name, &*video.media_type),
            ("Talk", "Talk.mp4", "video/mp4")
        );
        assert_eq!(cli.sent(), Vec::from_iter(0..PARTS));
        let client = Client::new();
        assert_only_video(&client, &video, &file(SIZE)).await;
    });
}

#[test]
fn a_part_that_occurs_twice_is_sent_once() {
    with_nodes(NO_LIMIT, async {
        let data = [file(2_000), file(2_000), file(500)].concat();
        let cli = Cli::with_file(&data);
        let video = cli.put().await.unwrap();
        assert_eq!(cli.sent(), [0, 1, 4]);
        assert_plays(&Client::new(), &video, &data).await;
    });
}

#[test]
fn a_run_after_an_edit_sends_only_the_edited_parts() {
    with_nodes(NO_LIMIT, async {
        let mut data = file(SIZE);
        let cli = Cli::with_file(&data);
        let before = cli.put().await.unwrap();
        cli.sent();

        data[4_500..5_500].fill(7);
        cli.edit(4_500, &data[4_500..5_500]);
        let after = cli.put().await.unwrap();
        assert_eq!(cli.sent(), [4, 5]);
        let client = Client::new();
        assert_plays(&client, &after, &data).await;
        assert_plays(&client, &before, &file(SIZE)).await;
    });
}

/// Edits the file once its first part has been sent, while the last ones have not.
async fn put_during_edit(offset: usize, data: &'static [u8]) -> Result<VideoInfo, PutError> {
    let cli = Cli::with_file(&file(SIZE));
    let env = cli.env.clone();
    let edit = once(sent(1), move || edit(&env, offset, data));
    cli.put_and(edit).await
}

#[test]
fn an_edit_during_the_upload_never_ends_up_in_the_video() {
    for (offset, data) in [(SIZE - 1, "!"), (SIZE, "it grew")] {
        with_nodes(NO_LIMIT, async move {
            let result = put_during_edit(offset, data.as_bytes()).await;
            assert!(matches!(result, Err(PutError::Changed)), "{result:?}");
            assert_eq!(Client::new().videos().await, []);
        });
    }
    with_nodes(NO_LIMIT, async {
        let already_sent = put_during_edit(0, b"edit").await.unwrap();
        assert_plays(&Client::new(), &already_sent, &file(SIZE)).await;
    });
}

#[test]
fn an_empty_file_is_saved_without_sending_a_part() {
    with_nodes(NO_LIMIT, async {
        let cli = Cli::with_file(b"");
        let video = cli.put().await.unwrap();
        assert_eq!((&*video.title, video.size), ("Talk", 0));
        assert!(cli.sent().is_empty());
        assert_only_video(&Client::new(), &video, b"").await;
    });
}

#[test]
fn a_file_that_cannot_be_read_or_is_too_large_is_never_sent() {
    with_nodes(NO_LIMIT, async {
        let cli = Cli::new();
        let result = cli.put().await;
        assert!(matches!(result, Err(PutError::Unreadable(_))), "{result:?}");
        assert!(cli.exchanges.lock().unwrap().is_empty());

        let file = cli.env.disk.open_or_create(Path::new(VIDEO)).unwrap();
        file.set_len(MAX_CHUNKS as u64 * u64::from(PART) + 1)
            .unwrap();
        let result = cli.put().await;
        assert!(
            matches!(result, Err(PutError::TooLarge { part_size: PART })),
            "{result:?}"
        );
        assert!(cli.sent().is_empty());
    });
}

fn nodes_with_torn_writes() -> Sim<'static> {
    let mut builder = builder(1);
    builder.fs().block_size(512);
    let mut sim = builder.build();
    start_nodes(&mut sim, NO_LIMIT, PART);
    sim
}

/// Runs the test, and cuts the power of the gateway for three seconds, this long after the test
/// began.
fn run_with_power_cut(after: Duration, test: impl Future<Output = ()> + 'static) {
    let mut sim = nodes_with_torn_writes();
    let began = Rc::new(Cell::new(None));
    let note = Rc::clone(&began);
    let test = Box::pin(test);
    let noted = async move {
        note.set(sim_elapsed());
        test.await;
    };
    start_client(&mut sim, once_ready(noted));
    let mut finished = false;
    let mut run_for = |sim: &mut Sim<'_>, time: Duration| {
        while !finished && began.get().is_none_or(|start| sim.elapsed() < start + time) {
            finished = sim.step().unwrap();
        }
        finished
    };
    run_for(&mut sim, after);
    sim.crash(GATEWAY);
    let finished = run_for(&mut sim, after + POWER_CUT);
    sim.bounce(GATEWAY);
    if !finished {
        sim.run().unwrap();
    }
}

/// Moments spread over a whole upload, from its first request to its last answer.
fn moments() -> impl Iterator<Item = Duration> {
    let length = Rc::new(Cell::new(Duration::ZERO));
    let measured = Rc::clone(&length);
    let upload = async move {
        let start = sim_elapsed().unwrap();
        Cli::with_file(&file(SIZE)).put().await.unwrap();
        measured.set(sim_elapsed().unwrap() - start);
    };
    run(nodes_with_torn_writes(), once_ready(upload));
    (0..MOMENTS).map(move |moment| length.get() * moment / MOMENTS)
}

#[test]
fn an_upload_goes_on_after_a_power_cut_of_the_server() {
    let interrupted = Arc::new(AtomicU64::new(0));
    for at in moments() {
        let interrupted = Arc::clone(&interrupted);
        run_with_power_cut(at, async move {
            let start = sim_elapsed().unwrap();
            let cli = Cli::with_file(&file(SIZE));
            let video = cli.put().await.unwrap();
            if sim_elapsed().unwrap() > start + at + POWER_CUT {
                interrupted.fetch_add(1, Ordering::Relaxed);
            }
            // Only the four that were on their way can go out again.
            let sent = cli.sent();
            assert!(sent.len() <= PARTS + 4, "{at:?}: {sent:?}");
            let client = Client::new();
            client.wait(3).await;
            assert_only_video(&client, &video, &file(SIZE)).await;
        });
    }
    // At the very end, the last answer can already be on its way.
    let interrupted = interrupted.load(Ordering::Relaxed);
    assert!(interrupted > u64::from(MOMENTS) * 9 / 10, "{interrupted}");
}

/// Kills the CLI at the given moment, and starts it again after ten seconds.
async fn put_twice(at: Duration) {
    let cli = Cli::with_file(&file(SIZE));
    assert!(cli.env.timeout(at, cli.put()).await.is_err());
    cli.sent();

    let client = Client::new();
    client.wait(10).await;
    // The first run can have saved the video without hearing of it.
    let saved = client.videos().await.len();
    let lacking = lacking(&client).await;
    let video = cli.put().await.unwrap();
    assert_eq!(cli.sent(), lacking, "{at:?}");
    assert_eq!(client.videos().await.len(), saved + 1);
    assert_plays(&client, &video, &file(SIZE)).await;
}

#[test]
fn a_second_run_sends_only_what_the_server_lacks() {
    for at in moments() {
        run(nodes_with_torn_writes(), once_ready(put_twice(at)));
    }
}

#[test]
fn a_second_run_works_after_both_sides_were_killed() {
    for at in moments() {
        run_with_power_cut(at, put_twice(at));
    }
}

#[test]
fn a_failed_write_on_every_node_stops_no_upload() {
    let mut sim = builder(1).build();
    let machines = start_nodes(&mut sim, NO_LIMIT, PART);
    let test = async move {
        let cli = Cli::with_file(&file(SIZE));
        let disks = machines.clone().map(|machine| machine.disk);
        let fail = once(sent(1), move || {
            for disk in &disks {
                disk.break_after(0, Fault::FailOnce);
            }
        });
        let video = cli.put_and(fail).await.unwrap();
        assert!(machines.iter().all(|machine| machine.disk.repair()));
        let sent = cli.sent();
        assert!(sent.len() <= PARTS + 4, "{sent:?}");
        assert_plays(&Client::new(), &video, &file(SIZE)).await;
    };
    run(sim, once_ready(test));
}

/// The first gateway dies or falls silent in the middle of an upload.
fn lose_the_first_gateway(dies: bool, longest: Duration) {
    let mut sim = builder(1).build();
    start_nodes(&mut sim, NO_LIMIT, PART);
    let (lost, losing) = (Arc::new(AtomicBool::new(false)), Rc::new(Cell::new(false)));
    let (lose, done) = (Arc::clone(&lost), Rc::clone(&losing));
    let test = async move {
        let cli = Cli::seeded(3, &NODES);
        cli.edit(0, &file(SIZE));
        let start = sim_elapsed().unwrap();
        let lose = once(sent(3), move || lose.store(true, Ordering::Relaxed));
        let uploaded = cli.upload_and(lose).await.unwrap();
        let took = sim_elapsed().unwrap() - start;
        assert!(done.get() && took < longest, "{took:?}");
        assert_eq!(uploaded.gateway.to_string(), "http://node-2:8080");
        let sent = cli.sent();
        assert!(sent.len() <= PARTS + 4, "{sent:?}");
        for node in &NODES[1..] {
            assert_only_video(&Client::of(node), &uploaded.video, &file(SIZE)).await;
        }
    };
    start_client(&mut sim, once_ready(test));
    while !lost.load(Ordering::Relaxed) {
        sim.step().unwrap();
    }
    losing.set(true);
    if dies {
        sim.crash(GATEWAY);
    } else {
        sim.partition("client", GATEWAY);
    }
    sim.run().unwrap();
}

#[test]
fn an_upload_moves_on_when_its_gateway_dies() {
    lose_the_first_gateway(true, Duration::from_secs(20));
}

#[test]
fn an_upload_moves_on_when_its_gateway_falls_silent() {
    lose_the_first_gateway(false, Duration::from_secs(70));
}

#[test]
fn an_expired_upload_is_replaced() {
    const THIRTEEN_HOURS: Duration = Duration::from_secs(13 * 60 * 60);
    fn all_read(progress: &Progress<'_>) -> bool {
        matches!(progress, Progress::Read { parts: PARTS, .. })
    }
    type When = Box<dyn Fn(&Progress<'_>) -> bool + Send + Sync>;
    let moments: [(When, usize); 3] = [
        (Box::new(all_read), 0),
        (Box::new(sent(3)), 4),
        (Box::new(sent(PARTS)), 0),
    ];
    for (when, most_repeats) in moments {
        let mut sim = builder(1).build();
        let machines = start_nodes(&mut sim, NO_LIMIT, PART);
        let test = async move {
            let cli = Cli::with_file(&file(SIZE));
            let expire = once(when, move || {
                for machine in &machines {
                    machine.clock.advance(THIRTEEN_HOURS);
                }
            });
            let video = cli.put_and(expire).await.unwrap();
            assert_eq!(cli.count_opened(), 2);
            let sent = cli.sent();
            assert!(sent.len() <= PARTS + most_repeats, "{sent:?}");
            let client = Client::new();
            assert_only_video(&client, &video, &file(SIZE)).await;
        };
        run(sim, once_ready(test));
    }
}

#[test]
fn a_full_server_stops_the_upload_at_once() {
    with_nodes(5_000, async {
        let cli = Cli::with_file(&file(2_000));
        let fits = cli.put().await.unwrap();
        cli.edit(0, &file(SIZE));
        let start = sim_elapsed().unwrap();
        let result = cli.put().await;
        let Err(PutError::Refused(refusal)) = result else {
            panic!("{result:?}");
        };
        assert_eq!(refusal.status, StatusCode::INSUFFICIENT_STORAGE);
        assert_eq!(refusal.reason, "no room is left for chunks");
        assert!(sim_elapsed().unwrap() - start < Duration::from_secs(2));
        let client = Client::new();
        assert_only_video(&client, &fits, &file(2_000)).await;
    });
}

/// Uploads a file and expects this to stall. Returns the reason, and how long the CLI went
/// on after its last progress.
async fn stall(
    cli: &Cli,
    report: impl Fn(Progress<'_>) + Send + Sync + 'static,
) -> (RequestError, Duration) {
    let last = Arc::new(Mutex::new(sim_elapsed().unwrap()));
    let noted = Arc::clone(&last);
    let result = cli.put_and(move |progress| {
        if !matches!(progress, Progress::Waiting(_)) {
            *noted.lock().unwrap() = sim_elapsed().unwrap();
        }
        report(progress);
    });
    match result.await {
        Err(PutError::Stalled(reason)) => (reason, sim_elapsed().unwrap() - *last.lock().unwrap()),
        other => panic!("{other:?}"),
    }
}

fn assert_two_minutes(time: Duration) {
    assert!((120_000..120_100).contains(&time.as_millis()), "{time:?}");
}

#[test]
fn an_unreachable_server_is_given_up_after_two_minutes() {
    let mut sim = builder(1).build();
    sim.host(GATEWAY, pending);
    run(sim, async {
        let cli = Cli::with_file(&file(SIZE));
        let tries = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&tries);
        let (reason, time) = stall(&cli, move |_| {
            counted.fetch_add(1, Ordering::Relaxed);
        })
        .await;
        assert!(matches!(reason, RequestError::Unreachable(_)), "{reason:?}");
        assert_two_minutes(time);
        // With pauses of 2.5 to 5 seconds, after some shorter ones.
        let tries = tries.load(Ordering::Relaxed);
        assert!((25..55).contains(&tries), "{tries}");
    });
}

#[test]
fn a_silent_server_is_given_up_two_minutes_after_the_last_progress() {
    with_nodes(NO_LIMIT, async {
        let cli = Cli::with_file(&file(SIZE));
        let silence = once(sent(5), || hold("client", GATEWAY));
        let (reason, time) = stall(&cli, silence).await;
        assert!(matches!(reason, RequestError::TooSlow(_)), "{reason:?}");
        assert_two_minutes(time);

        release("client", GATEWAY);
        cli.sent();
        let client = Client::new();
        client.wait(1).await;
        let lacking = lacking(&client).await;
        assert!(lacking.len() <= PARTS - 5);
        cli.put().await.unwrap();
        assert_eq!(cli.sent(), lacking);
    });
}

#[test]
fn an_upload_goes_on_when_the_network_is_back_in_time() {
    with_nodes(NO_LIMIT, async {
        let cli = Cli::with_file(&file(SIZE));
        let silence = once(sent(5), || hold("client", GATEWAY));
        let back = async {
            cli.env.clock.sleep(Duration::from_secs(110)).await;
            release("client", GATEWAY);
        };
        let (video, ()) = tokio::join!(cli.put_and(silence), back);
        assert!(sim_elapsed().unwrap() > Duration::from_secs(110));
        let client = Client::new();
        assert_only_video(&client, &video.unwrap(), &file(SIZE)).await;
    });
}

async fn listen() -> Box<dyn Listener> {
    let env = Env::simulated(1, SimDisk::new());
    let address = (Ipv4Addr::UNSPECIFIED, PORT).into();
    env.network.listen(address).await.unwrap()
}

/// Answers each request with what `answer` makes of its first line and headers.
async fn serve(listener: Box<dyn Listener>, answer: impl Fn(&str) -> (u16, String)) {
    loop {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let head = loop {
            stream.read_buf(&mut request).await.unwrap();
            let text = String::from_utf8_lossy(&request);
            if let Some((head, _)) = text.split_once("\r\n\r\n") {
                break head.to_owned();
            }
        };
        let length = head.split_once("content-length: ").map_or(0, |(_, rest)| {
            rest.lines().next().unwrap().parse::<usize>().unwrap()
        });
        while request.len() < head.len() + 4 + length {
            stream.read_buf(&mut request).await.unwrap();
        }
        let (status, body) = answer(&head);
        let length = body.len();
        let answer = format!("HTTP/1.1 {status} Status\r\ncontent-length: {length}\r\n\r\n{body}");
        stream.write_all(answer.as_bytes()).await.unwrap();
    }
}

fn with_server(
    answer: impl Fn(&str) -> (u16, String) + Clone + 'static,
    test: impl Future<Output = ()> + 'static,
) {
    let mut sim = builder(1).build();
    sim.host(GATEWAY, move || {
        let answer = answer.clone();
        async {
            serve(listen().await, answer).await;
            Ok(())
        }
    });
    run(sim, test);
}

#[test]
fn only_errors_that_may_pass_are_tried_again() {
    for status in [302, 400, 404, 422, 507] {
        with_server(move |_| (status, String::new()), async move {
            let result = Cli::with_file(b"data").put().await;
            let Err(PutError::Refused(refusal)) = result else {
                panic!("{result:?}");
            };
            assert_eq!(refusal.status, status);
            assert!(sim_elapsed().unwrap() < Duration::from_secs(1));
        });
    }
    for status in [408, 429, 500, 502, 503] {
        with_server(move |_| (status, String::new()), async move {
            let (reason, time) = stall(&Cli::with_file(b"data"), |_| {}).await;
            let RequestError::Refused(refusal) = reason else {
                panic!("{reason:?}");
            };
            assert_eq!(refusal.status, status);
            assert_two_minutes(time);
        });
    }
}

#[test]
fn a_request_without_an_answer_is_sent_again_after_a_minute() {
    let mut sim = builder(1).build();
    sim.host(GATEWAY, || async {
        let listener = listen().await;
        let _unanswered = listener.accept().await;
        serve(listener, |_| (400, String::new())).await;
        Ok(())
    });
    run(sim, async {
        let result = Cli::with_file(b"data").put().await;
        assert!(matches!(result, Err(PutError::Refused(_))), "{result:?}");
        let time = sim_elapsed().unwrap().as_secs();
        assert!((60..62).contains(&time), "{time}");
    });
}

#[test]
fn a_request_keeps_its_id_when_it_is_tried_again() {
    let ids = Arc::new(Mutex::new(Vec::new()));
    let noted = Arc::clone(&ids);
    let answer = move |head: &str| {
        let (_, rest) = head.split_once("idempotency-key: ").unwrap();
        let mut ids = noted.lock().unwrap();
        ids.push(rest.lines().next().unwrap().to_owned());
        match ids.len() {
            3 => (201, opened(PART)),
            6 => (400, String::new()),
            _ => (500, String::new()),
        }
    };
    with_server(answer, async {
        let result = Cli::with_file(b"data").put().await;
        assert!(matches!(result, Err(PutError::Refused(_))), "{result:?}");
    });
    let ids = ids.lock().unwrap();
    let (open, commit) = (&ids[0], &ids[3]);
    assert_ne!(open, commit);
    assert!(ids[..3].iter().all(|id| id == open), "{ids:?}");
    assert!(ids[3..].iter().all(|id| id == commit), "{ids:?}");
}

#[test]
fn an_answer_that_makes_no_sense_stops_the_upload() {
    with_server(|_| (200, "<html>".into()), async {
        let result = Cli::with_file(b"data").put().await;
        assert!(matches!(result, Err(PutError::Json(_))), "{result:?}");
    });
    for part_size in [0, u32::MAX] {
        with_server(move |_| (201, opened(part_size)), async move {
            let result = Cli::with_file(b"data").put().await;
            assert!(
                matches!(result, Err(PutError::PartSize(size)) if size == part_size),
                "{result:?}"
            );
        });
    }
}

fn opened(part_size: u32) -> String {
    let upload = OpenedUpload {
        id: UploadId::from_bytes([1; 16]),
        deadline: Timestamp::from_millis(u64::MAX),
        part_size,
    };
    serde_json::to_string(&upload).unwrap()
}

#[test]
fn a_server_that_forgets_every_part_is_given_up() {
    let hash = ChunkId::of(b"data");
    let answer = move |head: &str| {
        if head.starts_with("PUT ") {
            (200, serde_json::to_string(&StoredPart { hash }).unwrap())
        } else if head.contains("/commit ") {
            let missing = vec![hash];
            (
                409,
                serde_json::to_string(&MissingParts { missing }).unwrap(),
            )
        } else {
            (201, opened(PART))
        }
    };
    with_server(answer, async {
        let (reason, time) = stall(&Cli::with_file(b"data"), |_| {}).await;
        assert!(matches!(reason, RequestError::LostParts), "{reason:?}");
        assert_two_minutes(time);
    });
}

#[test]
fn a_server_that_forgets_every_upload_is_given_up() {
    let answer = |head: &str| {
        if head.starts_with("POST /v1/uploads ") {
            (201, opened(PART))
        } else {
            (404, String::new())
        }
    };
    with_server(answer, async {
        let (reason, time) = stall(&Cli::with_file(b"data"), |_| {}).await;
        let RequestError::Refused(refusal) = reason else {
            panic!("{reason:?}");
        };
        assert_eq!(refusal.status, StatusCode::NOT_FOUND);
        assert_two_minutes(time);
    });
}
