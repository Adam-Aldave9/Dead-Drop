use std::{
    collections::BTreeSet,
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use bytes::Bytes;
use reel_env::Env;
use reel_types::{Quality, VideoId};
use tokio::time::Instant;

use crate::{Gateways, WatchError, client::Client, playlist};

/// As much as the player of the web page holds.
const BUFFER: Duration = Duration::from_secs(12);
/// A viewer with a full buffer looks again after this long at the earliest.
const SHORTEST_WAIT: Duration = Duration::from_millis(100);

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
    let path = format!("/v1/videos/{video}/master.m3u8");
    let master = playlist::master(&path, &client.fetch(&path).await?)?;
    let picture = match quality {
        Some(quality) => master.pictures.get(&quality),
        None => master.pictures.values().next_back(),
    };
    let picture = picture.ok_or(WatchError::NoSuchQuality)?;

    let viewer = Viewer {
        env,
        client,
        playhead: Mutex::new(Playhead::new(1 + usize::from(master.sound.is_some()))),
        received,
    };
    let sound = async {
        match &master.sound {
            Some(sound) => viewer.follow(1, sound).await,
            None => Ok(()),
        }
    };
    tokio::try_join!(viewer.follow(0, picture), sound)?;
    let left = viewer.playhead().left(viewer.env.clock.instant());
    viewer.env.clock.sleep(left).await;
    let playhead = viewer.playhead();
    Ok(Watched {
        qualities: master.pictures.keys().copied().collect(),
        has_sound: master.sound.is_some(),
        length: playhead.length,
        stalls: playhead.stalls.clone(),
    })
}

struct Viewer<F> {
    env: Env,
    client: Client,
    playhead: Mutex<Playhead>,
    received: F,
}

impl<F: Fn(&str, &Bytes)> Viewer<F> {
    async fn follow(&self, track: usize, path: &str) -> Result<(), WatchError> {
        let segments = playlist::segments(path, &self.client.fetch(path).await?)?;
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
        let data = self.client.fetch(path).await?;
        (self.received)(path, &data);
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

/// Where the video would be on a screen.
struct Playhead {
    position: Duration,
    /// When it was there. Empty until every track has begun, because only then a player starts.
    seen: Option<Instant>,
    /// How far each track can be played. A track that is complete no longer holds up the others.
    playable: Vec<Duration>,
    length: Duration,
    stalls: Vec<Stall>,
}

impl Playhead {
    fn new(tracks: usize) -> Self {
        Self {
            position: Duration::ZERO,
            seen: None,
            playable: vec![Duration::ZERO; tracks],
            length: Duration::ZERO,
            stalls: Vec::new(),
        }
    }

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
}
