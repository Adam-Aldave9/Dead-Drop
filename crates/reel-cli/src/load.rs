use std::{collections::BTreeMap, error::Error, iter, num::NonZeroU32, time::Duration};

use reel_env::Env;
use reel_types::{
    NodeId, VideoId,
    api::{MOST_REPORTED_EVENTS, PlaybackReport, PlayerEvent, VideoInfo, VideoList},
};
use tokio::{sync::Notify, task::JoinSet};

use crate::{
    Gateways, LoadError, Stall, StatusError, WatchError, client::Client, cluster::time,
    watch::Viewer,
};

const LIST_PATH: &str = "/v1/videos";
/// The last viewer starts this long after the first.
const TIME_TO_START: Duration = Duration::from_secs(5);
/// As often as the web page.
const REPORT_PERIOD: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub struct Load {
    pub video: VideoInfo,
    pub viewers: Vec<Viewed>,
}

/// What one viewer has seen.
#[derive(Debug)]
pub struct Viewed {
    /// The segments of the picture that began to play.
    pub plays: usize,
    pub stalls: Vec<Stall>,
    /// The longest time from a request for a segment until all of it was there.
    pub longest_wait: Duration,
    /// How many segments, of picture and sound, and init segments came from each node.
    pub served: BTreeMap<NodeId, usize>,
    /// Why the viewer did not see the end.
    pub problem: Option<WatchError>,
    pub unreported: Option<Unreported>,
}

/// Plays that a gateway may not have counted.
#[derive(Debug)]
pub struct Unreported {
    pub plays: usize,
    /// Why the last report failed.
    pub problem: StatusError,
}

impl Load {
    pub fn gave_up(&self) -> impl Iterator<Item = &WatchError> {
        self.viewers
            .iter()
            .filter_map(|viewer| viewer.problem.as_ref())
    }
}

/// Lets this many viewers watch the largest size of a video, and takes as long as the video does.
/// Each one tells its gateway what it plays, like the web page.
pub async fn load(
    env: Env,
    gateways: Gateways,
    name: &str,
    viewers: NonZeroU32,
) -> Result<Load, LoadError> {
    let video = find(&env, &gateways, name).await?;
    let mut watching = JoinSet::new();
    for number in 0..viewers.get() {
        let (env, gateways, id) = (env.clone(), gateways.clone(), video.id);
        let delay = TIME_TO_START * number / viewers.get();
        watching.spawn(async move {
            env.clock.sleep(delay).await;
            let client = Client::for_viewer(env.clone(), gateways, number as usize);
            view(env, client, id).await
        });
    }
    let mut load = Load {
        video,
        viewers: Vec::new(),
    };
    while let Some(viewed) = watching.join_next().await {
        load.viewers.push(viewed?);
    }
    Ok(load)
}

async fn find(env: &Env, gateways: &Gateways, name: &str) -> Result<VideoInfo, LoadError> {
    let client = Client::new(env.clone(), gateways.clone(), Box::new(|_| {}));
    let mut list = client.get::<VideoList>(gateways.turn(0), LIST_PATH).await;
    for gateway in gateways.iter().skip(1) {
        if list.is_ok() {
            break;
        }
        list = client.get(gateway, LIST_PATH).await;
    }
    let mut videos = list?.videos;
    let has_id = |video: &VideoInfo| video.id.to_string() == name;
    let has_title = |video: &VideoInfo| video.title == name;
    let found = videos.iter().position(has_id);
    let found = found.or_else(|| videos.iter().position(has_title));
    match found {
        Some(index) => Ok(videos.swap_remove(index)),
        None => Err(LoadError::NoSuchVideo(name.to_owned())),
    }
}

async fn view(env: Env, client: Client, video: VideoId) -> Viewed {
    let viewer = Viewer::new(env.clone(), client, |_, _| {});
    let is_over = Notify::new();
    let playing = async {
        let result = viewer.play(video, None).await;
        is_over.notify_one();
        result
    };
    // It runs beside the player instead of being dropped with it, so no report is cut off.
    let reporting = async {
        let mut reports = Reports::default();
        loop {
            let is_leaving = tokio::select! {
                biased;
                () = is_over.notified() => true,
                () = env.clock.sleep(REPORT_PERIOD) => false,
            };
            let events = viewer.news(is_leaving);
            reports.send(viewer.client(), video, &events).await;
            if is_leaving {
                return reports;
            }
        }
    };
    let (result, reports) = tokio::join!(playing, reporting);
    Viewed {
        plays: reports.plays,
        stalls: viewer.stalls(),
        longest_wait: viewer.longest_wait(),
        served: viewer.served(),
        problem: result.err(),
        unreported: reports.unreported,
    }
}

#[derive(Default)]
struct Reports {
    plays: usize,
    unreported: Option<Unreported>,
}

impl Reports {
    async fn send(&mut self, client: &Client, video: VideoId, events: &[PlayerEvent]) {
        let path = format!("/v1/videos/{video}/events");
        for events in events.chunks(MOST_REPORTED_EVENTS) {
            let is_play = |event: &&PlayerEvent| matches!(event, PlayerEvent::Play { .. });
            let plays = events.iter().filter(is_play).count();
            self.plays += plays;
            let report = PlaybackReport {
                events: events.to_vec(),
            };
            let sent = match serde_json::to_vec(&report) {
                Ok(json) => client.report(&path, json.into()).await,
                Err(error) => Err(error.into()),
            };
            if let Err(problem) = sent {
                let before = self.unreported.as_ref().map_or(0, |before| before.plays);
                self.unreported = Some(Unreported {
                    plays: before + plays,
                    problem,
                });
            }
        }
    }
}

/// The result as text, with one line for each number.
pub fn summary(load: &Load) -> String {
    let viewers = &load.viewers;
    let plays: usize = viewers.iter().map(|viewer| viewer.plays).sum();
    let mut text = format!(
        "{} viewers of {}\nsegments played: {plays}\n",
        viewers.len(),
        load.video.title
    );
    let stalls = viewers.iter().flat_map(|viewer| &viewer.stalls);
    text += &format!("stalls: {}", stalls.clone().count());
    if let Some(longest) = stalls.map(|stall| stall.lasted).max() {
        text += &format!(", the longest {}", time(longest.as_millis() as u64));
    }
    let longest_wait = viewers.iter().map(|viewer| viewer.longest_wait).max();
    let longest_wait = longest_wait.unwrap_or_default().as_millis() as u64;
    text += &format!("\nlongest wait for a segment: {}\n", time(longest_wait));

    let mut served = BTreeMap::<_, usize>::new();
    for (node, count) in viewers.iter().flat_map(|viewer| &viewer.served) {
        *served.entry(node).or_default() += count;
    }
    if !served.is_empty() {
        let nodes = served
            .iter()
            .map(|(node, count)| format!("node {node}: {count}"));
        text += &format!("files served: {}\n", nodes.collect::<Vec<_>>().join(", "));
    }

    let unreported = || {
        viewers
            .iter()
            .filter_map(|viewer| viewer.unreported.as_ref())
    };
    if let Some(last) = unreported().next_back() {
        let plays: usize = unreported().map(|unreported| unreported.plays).sum();
        let reasons = reasons(&last.problem);
        text += &format!("plays that may not be counted: {plays} ({reasons})\n");
    }
    if let Some(problem) = load.gave_up().last() {
        let count = load.gave_up().count();
        text += &format!("viewers that gave up: {count} ({})\n", reasons(problem));
    }
    text
}

fn reasons(problem: &(dyn Error + 'static)) -> String {
    let causes = iter::successors(Some(problem), |&error| error.source());
    let mut reasons: Vec<_> = causes.map(ToString::to_string).collect();
    reasons.dedup();
    reasons.join(": ")
}
