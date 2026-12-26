//! Viewers who come and go, and tell their gateways what they play.

use std::{num::NonZeroU32, rc::Rc, time::Duration};

use futures_util::future::join_all;
use reel_cli::{Crowd, Load, LoadError};
use reel_env::Env;
use reel_meta::State;
use reel_sim::{dice::Dice, millis};
use reel_types::{Progress, VideoId};
use serde::{Deserialize, Serialize};

use crate::{
    gateway::HTTP_PORT,
    nodes::{FIVE, Node, host},
};

/// Once nothing fails any more. The longest of 2,231 viewings had to wait for 272 milliseconds.
const LONGEST_WAIT: Duration = Duration::from_secs(1);

/// From then on, so many people watch at a time, until nothing fails any more.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Audience {
    #[serde(with = "millis")]
    pub at: Duration,
    pub viewers: NonZeroU32,
}

pub fn draw(seed: u64) -> Audience {
    let dice = Dice::new(seed.rotate_left(56));
    Audience {
        at: dice.millis(2_000..6_000),
        viewers: NonZeroU32::MIN.saturating_add(dice.number(0..3) as u32),
    }
}

/// They watch any finished video for a while, and then another one.
pub async fn work(env: Env, dice: Dice, audience: Audience, nodes: Vec<Rc<Node>>, until: Duration) {
    env.clock.sleep(audience.at).await;
    loop {
        let left = until.saturating_sub(turmoil::sim_elapsed().unwrap());
        if left.is_zero() {
            return;
        }
        let state = nodes
            .iter()
            .find(|node| node.leads())
            .and_then(|node| node.state());
        let videos = state.map(|state| finished(&state)).unwrap_or_default();
        if !videos.is_empty() {
            let video = *dice.pick(&videos);
            let length = dice.millis(1_000..8_000).min(left);
            // Somebody may delete the video, and any node may fail.
            let _ = watch(&env, video, audience.viewers, Some(length)).await;
        }
        env.clock.sleep(dice.millis(100..1_000)).await;
    }
}

fn finished(state: &State) -> Vec<VideoId> {
    let is_finished = |video: &VideoId| {
        let record = state.processing(*video);
        record.is_some_and(|record| match &record.progress {
            Progress::Planned(planned) => !planned.versions.is_empty(),
            Progress::Unplanned | Progress::Refused(_) => false,
        })
    };
    let videos = state.videos();
    let videos = videos.iter().map(|video| video.id);
    videos.filter(is_finished).collect()
}

/// One viewer watches each of these videos. The log may still be away.
pub async fn check_that_nobody_waits(env: &Env, videos: &[VideoId]) {
    let watching = videos.iter().map(async |&video| {
        let load = watch(env, video, NonZeroU32::MIN, None).await.unwrap();
        for viewer in load.viewers {
            let (waited, problem) = (viewer.longest_wait, viewer.problem);
            assert!(problem.is_none(), "rule 7: {video} stopped: {problem:?}");
            assert!(waited < LONGEST_WAIT, "rule 7: {video} took {waited:?}");
        }
    });
    join_all(watching).await;
}

async fn watch(
    env: &Env,
    video: VideoId,
    viewers: NonZeroU32,
    length: Option<Duration>,
) -> Result<Load, LoadError> {
    let gateways = FIVE.map(|node| format!("http://{}:{HTTP_PORT}", host(node)));
    let gateways = gateways.join(",").parse().unwrap();
    let crowd = Crowd {
        viewers,
        over: length.unwrap_or_default() / 2,
        length,
    };
    reel_cli::load(env.clone(), gateways, &video.to_string(), crowd).await
}
