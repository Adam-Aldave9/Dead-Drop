use std::{
    collections::BTreeMap, error::Error, future::pending, iter, num::NonZeroU32, time::Duration,
};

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
/// As often as the web page.
const REPORT_PERIOD: Duration = Duration::from_secs(10);

/// How many viewers there are, and when they come and go.
#[derive(Debug, Clone, Copy)]
pub struct Crowd {
    /// So many watch at a time.
    pub viewers: NonZeroU32,
    /// All of them have started after this time.
    pub over: Duration,
    /// After this time everyone leaves. Until then, a new viewer takes the place of each one that
    /// reaches the end, but not of one that gives up. If empty, each viewer plays the video once.
    pub length: Option<Duration>,
}

#[derive(Debug)]
pub struct Load {
    pub video: VideoInfo,
    pub crowd: Crowd,
    /// Also those that took the place of another.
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
    /// Why the viewer gave up.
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

/// Lets a crowd watch the largest size of a video. Each viewer tells its gateway what it plays, like
/// the web page.
pub async fn load(
    env: Env,
    gateways: Gateways,
    name: &str,
    crowd: Crowd,
) -> Result<Load, LoadError> {
    if crowd.length.is_some_and(|length| length < crowd.over) {
        return Err(LoadError::TooShort);
    }
    let video = find(&env, &gateways, name).await?;
    let start = env.clock.instant();
    let mut watching = JoinSet::new();
    for number in 0..crowd.viewers.get() {
        let (env, gateways, id) = (env.clone(), gateways.clone(), video.id);
        let delay = crowd.over / crowd.viewers.get() * number;
        watching.spawn(async move {
            env.clock.sleep(delay).await;
            let mut viewers = Vec::new();
            loop {
                let time_left = crowd.length.map(|length| {
                    let passed = env.clock.instant().saturating_duration_since(start);
                    length.saturating_sub(passed)
                });
                if !viewers.is_empty() && time_left.is_none_or(|left| left.is_zero()) {
                    return viewers;
                }
                let client = Client::for_viewer(env.clone(), gateways.clone(), number as usize);
                let viewed = view(&env, client, id, time_left).await;
                let has_given_up = viewed.problem.is_some();
                viewers.push(viewed);
                if has_given_up {
                    return viewers;
                }
            }
        });
    }
    let mut load = Load {
        video,
        crowd,
        viewers: Vec::new(),
    };
    while let Some(viewers) = watching.join_next().await {
        load.viewers.extend(viewers?);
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

/// The viewer leaves when its time is over, or else at the end of the video.
async fn view(env: &Env, client: Client, video: VideoId, time_left: Option<Duration>) -> Viewed {
    let viewer = Viewer::new(env.clone(), client, |_, _| {});
    let is_over = Notify::new();
    let playing = async {
        let problem = tokio::select! {
            biased;
            () = leave(env, time_left) => None,
            result = viewer.play(video, None) => result.err(),
        };
        viewer.stop();
        is_over.notify_one();
        problem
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
    let (problem, reports) = tokio::join!(playing, reporting);
    Viewed {
        plays: reports.plays,
        stalls: viewer.stalls(),
        longest_wait: viewer.longest_wait(),
        served: viewer.served(),
        problem,
        unreported: reports.unreported,
    }
}

async fn leave(env: &Env, time_left: Option<Duration>) {
    match time_left {
        Some(time_left) => env.clock.sleep(time_left).await,
        None => pending().await,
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
    let mut text = format!("{} viewers of {}", viewers.len(), load.video.title);
    if load.crowd.length.is_some() {
        text += &format!(", {} at a time", load.crowd.viewers);
    }
    text += &format!("\nsegments played: {plays}\n");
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
