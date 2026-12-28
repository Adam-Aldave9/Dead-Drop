use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use bytes::Bytes;
use tokio::time::Instant;
use video_env::Env;
use video_types::{NodeId, Quality, VideoId, api::PlayerEvent};

use crate::{
    Gateways, WatchError,
    client::Client,
    playlist::{self, Segment},
};

/// As much as the player of the web page holds.
const BUFFER: Duration = Duration::from_secs(12);
/// A viewer with a full buffer looks again after this long at the earliest.
const SHORTEST_WAIT: Duration = Duration::from_millis(100);
/// The number of this track. The sound comes after it.
const PICTURE: usize = 0;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Watched {
    /// All that this version of the video comes in.
    pub qualities: BTreeSet<Quality>,
    pub has_sound: bool,
    pub length: Duration,
    pub stalls: Vec<Stall>,
}

/// The video stood still, because the next segment had not arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stall {
    /// The position in the video.
    pub at: Duration,
    pub lasted: Duration,
}

/// Plays the newest version of a video from beginning to end, without a screen. It takes as long
/// as the video does, and like a player it holds only a few seconds ahead. When a gateway fails,
/// the next one takes over.
///
/// It plays the largest quality if none is given. `received` gets the path and the bytes of each
/// segment and init segment as it arrives.
pub async fn watch(
    env: Env,
    gateways: Gateways,
    video: VideoId,
    quality: Option<Quality>,
    received: impl Fn(&str, &Bytes),
) -> Result<Watched, WatchError> {
    let client = Client::new(env.clone(), gateways, Box::new(|_| {}));
    Viewer::new(env, client, received)
        .play(video, quality)
        .await
}

pub(crate) struct Viewer<F> {
    env: Env,
    client: Client,
    playhead: Mutex<Playhead>,
    received: F,
}

impl<F: Fn(&str, &Bytes)> Viewer<F> {
    pub(crate) fn new(env: Env, client: Client, received: F) -> Self {
        Self {
            env,
            client,
            playhead: Mutex::default(),
            received,
        }
    }

    pub(crate) async fn play(
        &self,
        video: VideoId,
        quality: Option<Quality>,
    ) -> Result<Watched, WatchError> {
        let path = format!("/v1/videos/{video}/master.m3u8");
        let master = playlist::master(&path, &self.client.fetch(&path).await?.body)?;
        let picture = match quality {
            Some(quality) => master.pictures.get(&quality),
            None => master.pictures.values().next_back(),
        };
        let picture = picture.ok_or(WatchError::NoSuchQuality)?;
        let tracks = 1 + usize::from(master.sound.is_some());
        self.playhead().playable = vec![Duration::ZERO; tracks];

        let sound = async {
            match &master.sound {
                Some(sound) => self.follow(1, sound).await,
                None => Ok(()),
            }
        };
        tokio::try_join!(self.follow(PICTURE, picture), sound)?;
        let left = self.playhead().left(self.env.clock.instant());
        self.env.clock.sleep(left).await;
        let playhead = self.playhead();
        Ok(Watched {
            qualities: master.pictures.keys().copied().collect(),
            has_sound: master.sound.is_some(),
            length: playhead.length,
            stalls: playhead.stalls.clone(),
        })
    }

    /// What has happened since the last call. A stall is news once it is over, or once the viewer
    /// leaves.
    pub(crate) fn news(&self, is_leaving: bool) -> Vec<PlayerEvent> {
        let now = self.env.clock.instant();
        self.playhead().news(is_leaving, now)
    }

    /// Call this when nobody watches any longer. Otherwise the video would play on.
    pub(crate) fn stop(&self) {
        let now = self.env.clock.instant();
        self.playhead().stop(now);
    }

    pub(crate) fn client(&self) -> &Client {
        &self.client
    }

    pub(crate) fn stalls(&self) -> Vec<Stall> {
        self.playhead().stalls.clone()
    }

    pub(crate) fn longest_wait(&self) -> Duration {
        self.playhead().longest_wait
    }

    pub(crate) fn served(&self) -> BTreeMap<NodeId, usize> {
        self.playhead().served.clone()
    }

    async fn follow(&self, track: usize, path: &str) -> Result<(), WatchError> {
        let segments = playlist::segments(path, &self.client.fetch(path).await?.body)?;
        if track == PICTURE {
            self.playhead().starts = starts(&segments);
        }
        let mut init = None;
        let mut end = Duration::ZERO;
        for segment in segments {
            self.wait_for_room(end).await;
            if init.as_ref() != Some(&segment.init) {
                self.fetch(&segment.init).await?;
                init = Some(segment.init);
            }
            self.fetch(&segment.path).await?;
            end = end.saturating_add(segment.duration);
            let now = self.env.clock.instant();
            self.playhead().arrived(track, end, now);
        }
        let now = self.env.clock.instant();
        self.playhead().finished(track, now);
        Ok(())
    }

    async fn fetch(&self, path: &str) -> Result<(), WatchError> {
        let asked = self.env.clock.instant();
        let answer = self.client.fetch(path).await;
        self.playhead().waited(asked, self.env.clock.instant());
        let answer = answer?;
        if let Some(node) = answer.node {
            *self.playhead().served.entry(node).or_default() += 1;
        }
        (self.received)(path, &answer.body);
        Ok(())
    }

    /// Asks again after each wait, because the video may have stood still meanwhile.
    async fn wait_for_room(&self, end: Duration) {
        loop {
            let position = self.playhead().position(self.env.clock.instant());
            let excess = end.saturating_sub(position).saturating_sub(BUFFER);
            if excess.is_zero() {
                return;
            }
            self.env.clock.sleep(excess.max(SHORTEST_WAIT)).await;
        }
    }

    fn playhead(&self) -> MutexGuard<'_, Playhead> {
        self.playhead.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn starts(segments: &[Segment]) -> Vec<Duration> {
    let starts = segments.iter().scan(Duration::ZERO, |end, segment| {
        let start = *end;
        *end = end.saturating_add(segment.duration);
        Some(start)
    });
    starts.collect()
}

/// Where the video would be on a screen.
#[derive(Default)]
struct Playhead {
    position: Duration,
    /// When it was there. Empty until every track has begun, because only then a player starts, and
    /// after the viewer has stopped.
    seen: Option<Instant>,
    /// How far each track can be played. A track that is complete no longer holds up the others.
    playable: Vec<Duration>,
    length: Duration,
    stalls: Vec<Stall>,
    /// Where each segment of the picture starts.
    starts: Vec<Duration>,
    plays_told: usize,
    stalls_told: usize,
    /// For a segment or an init segment.
    longest_wait: Duration,
    /// How many segments and init segments came from each node.
    served: BTreeMap<NodeId, usize>,
}

impl Playhead {
    fn position(&mut self, now: Instant) -> Duration {
        let Some(seen) = self.seen else {
            return self.position;
        };
        self.seen = Some(now);
        let passed = now.saturating_duration_since(seen);
        let wanted = self.position.saturating_add(passed);
        let playable = self.playable.iter().copied().min();
        self.position = playable.map_or(wanted, |playable| wanted.min(playable));
        let missed = wanted.saturating_sub(self.position);
        if !missed.is_zero() {
            match self.stalls.last_mut() {
                Some(stall) if stall.at == self.position => stall.lasted += missed,
                Some(_) | None => self.stalls.push(Stall {
                    at: self.position,
                    lasted: missed,
                }),
            }
        }
        self.position
    }

    fn stop(&mut self, now: Instant) {
        self.position(now);
        self.seen = None;
    }

    fn arrived(&mut self, track: usize, end: Duration, now: Instant) {
        self.length = self.length.max(end);
        self.extend(track, end, now);
    }

    fn finished(&mut self, track: usize, now: Instant) {
        self.extend(track, Duration::MAX, now);
    }

    fn extend(&mut self, track: usize, end: Duration, now: Instant) {
        self.position(now);
        if let Some(playable) = self.playable.get_mut(track) {
            *playable = end;
        }
        if self.playable.iter().all(|playable| !playable.is_zero()) {
            self.seen = Some(now);
        }
    }

    fn left(&mut self, now: Instant) -> Duration {
        let position = self.position(now);
        self.length.saturating_sub(position)
    }

    fn waited(&mut self, asked: Instant, now: Instant) {
        let waited = now.saturating_duration_since(asked);
        self.longest_wait = self.longest_wait.max(waited);
    }

    fn news(&mut self, is_leaving: bool, now: Instant) -> Vec<PlayerEvent> {
        let position = self.position(now);
        let played = self.started_before(position);
        let start = (self.plays_told == 0 && played > 0).then_some(PlayerEvent::Start);
        let is_over = |stall: &Stall| is_leaving || stall.at < position;
        let over = self.stalls.partition_point(is_over);
        let plays = (self.plays_told..played).map(|segment| PlayerEvent::Play {
            segment: segment as u32,
        });
        let stalls = self.stalls.iter().take(over).skip(self.stalls_told);
        let stalls = stalls.map(|stall| PlayerEvent::Stall {
            segment: self.started_before(stall.at).saturating_sub(1) as u32,
            millis: u32::try_from(stall.lasted.as_millis()).unwrap_or(u32::MAX),
        });
        let news = start.into_iter().chain(plays).chain(stalls).collect();
        (self.plays_told, self.stalls_told) = (played, over);
        news
    }

    /// A segment that the video stands in front of has not started.
    fn started_before(&self, position: Duration) -> usize {
        self.starts.partition_point(|start| *start < position)
    }
}
