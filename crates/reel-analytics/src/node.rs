use std::{
    collections::BTreeMap,
    convert::Infallible,
    error::Error,
    mem,
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock},
    time::Duration,
};

use futures_util::future;
use reel_env::{Env, JobLost};
use reel_rpc::KnownMap;
use reel_types::{
    AnalyticsId, Change, ClusterEvent, Event, EventLog, Heat, Logged, Metadata, Offset, Outcome,
    Partition, PlaybackEvent, Record, RequestId, StoreError, TimeWindow, Topic, VideoId,
};

use crate::{Counts, Decision, FileError, Saved, Store, Thresholds, Timeline, WINDOW};

/// For something to save or to decide.
const LOOK_EVERY: Duration = Duration::from_secs(1);
const TRY_AGAIN: Duration = Duration::from_secs(5);
/// It has only one, so that the timeline is in order.
const CLUSTER_EVENTS: Partition = Partition::new(0);

/// The analytics role. It reads the log, and keeps what it has counted in a file.
pub struct AnalyticsNode {
    env: Env,
    log: Arc<dyn EventLog>,
    metadata: Arc<dyn Metadata>,
    map: Arc<KnownMap>,
    folder: PathBuf,
    thresholds: Thresholds,
    /// Only used off the async threads.
    file: Arc<RwLock<Option<Store>>>,
    memory: Mutex<Memory>,
}

/// What is not in the file yet comes again from the log after a crash.
#[derive(Default)]
struct Memory {
    /// Missing until the file is open and the log has said which partitions it has.
    counts: Option<Counts>,
    timeline: Option<Timeline>,
}

#[derive(Debug, thiserror::Error)]
pub enum NoAnswer {
    #[error("the counts are not complete right now")]
    CatchingUp,
    #[error(transparent)]
    File(#[from] FileError),
    #[error(transparent)]
    Stopped(#[from] JobLost),
}

impl AnalyticsNode {
    /// The caller holds the lock on `folder`.
    pub fn new(
        env: Env,
        log: Arc<dyn EventLog>,
        metadata: Arc<dyn Metadata>,
        map: Arc<KnownMap>,
        folder: PathBuf,
        thresholds: Thresholds,
    ) -> Self {
        Self {
            env,
            log,
            metadata,
            map,
            folder,
            thresholds,
            file: Arc::default(),
            memory: Mutex::default(),
        }
    }

    /// Never ends, whatever the log and the disk do. If it is dropped, the next start goes on from
    /// the last save.
    pub async fn run(&self) {
        let mut works = true;
        loop {
            let Err(error) = self.count(&mut works).await;
            if works {
                let error = &error as &dyn Error;
                tracing::warn!(error, "cannot save the counts right now");
            }
            works = false;
            self.env.clock.sleep(TRY_AGAIN).await;
        }
    }

    /// Starts from the file and ends when that fails, because then only the file knows what is in it.
    async fn count(&self, works: &mut bool) -> Result<Infallible, NoAnswer> {
        let mut saved = self.open().await?;
        self.memory().timeline = Some(mem::take(&mut saved.timeline));
        let partitions = self.partitions().await;
        self.memory().counts = Some(saved.counts(self.thresholds, partitions.iter().copied()));

        let playback = partitions
            .into_iter()
            .map(|partition| self.read_playback(partition));
        let playback = future::select_all(playback.map(Box::pin));
        tokio::select! {
            biased;
            result = self.save(works) => result,
            never = self.write_ticks() => match never {},
            never = self.propose() => match never {},
            never = self.read_cluster() => match never {},
            (never, ..) = playback => match never {},
        }
    }

    /// An open file is closed first. Two at the same time would damage it.
    async fn open(&self) -> Result<Saved, NoAnswer> {
        let (env, folder, file) = (self.env.clone(), self.folder.clone(), self.file.clone());
        let opening = self.env.blocking(move || {
            let mut file = file.write().unwrap_or_else(PoisonError::into_inner);
            *file = None;
            let (store, saved) = Store::open(&*env.disk, &folder)?;
            *file = Some(store);
            Ok(saved)
        });
        opening.await?
    }

    async fn ask_file<T: Send + 'static>(
        &self,
        question: impl FnOnce(&Store) -> Result<T, FileError> + Send + 'static,
    ) -> Result<T, NoAnswer> {
        let file = self.file.clone();
        let asking = self.env.blocking(move || {
            let file = file.read().unwrap_or_else(PoisonError::into_inner);
            let store = file.as_ref().ok_or(NoAnswer::CatchingUp)?;
            Ok(question(store)?)
        });
        asking.await?
    }

    async fn partitions(&self) -> Vec<Partition> {
        loop {
            match self.log.partitions(Topic::PlaybackEvents).await {
                Ok(partitions) => return partitions,
                Err(error) => tracing::debug!(%error, "cannot ask the log for its partitions"),
            }
            self.env.clock.sleep(TRY_AGAIN).await;
        }
    }

    async fn read_playback(&self, partition: Partition) -> Infallible {
        loop {
            let next = {
                let memory = self.memory();
                memory.counts.as_ref().map(|counts| counts.next(partition))
            };
            let next = next.unwrap_or_default();
            let records = self.read(Topic::PlaybackEvents, partition, next).await;
            if let Some(counts) = &mut self.memory().counts {
                for record in &records {
                    counts.apply(partition, record);
                }
            }
        }
    }

    async fn read_cluster(&self) -> Infallible {
        loop {
            let next = self.memory().timeline.as_ref().map(Timeline::next);
            let next = next.unwrap_or_default();
            let records = self.read(Topic::ClusterEvents, CLUSTER_EVENTS, next).await;
            if let Some(timeline) = &mut self.memory().timeline {
                for record in &records {
                    timeline.apply(record);
                }
            }
        }
    }

    async fn read(&self, topic: Topic, partition: Partition, from: Offset) -> Vec<Record> {
        // The log can have events ready for a long time. The other work has to go on meanwhile.
        tokio::task::yield_now().await;
        loop {
            match self.log.read(topic, partition, from).await {
                Ok(records) => return records,
                Err(error) => {
                    tracing::debug!(%topic, %partition, %error, "cannot read events right now");
                }
            }
            self.env.clock.sleep(TRY_AGAIN).await;
        }
    }

    async fn save(&self, works: &mut bool) -> Result<Infallible, NoAnswer> {
        loop {
            self.env.clock.sleep(LOOK_EVERY).await;
            let (counts, timeline) = {
                let mut memory = self.memory();
                let counts = memory.counts.as_mut().map(Counts::take_changes);
                let timeline = memory.timeline.as_mut().and_then(Timeline::take_changes);
                (counts.unwrap_or_default(), timeline)
            };
            if counts.is_empty() && timeline.is_none() {
                continue;
            }
            let saving = self.ask_file(move |file| file.save(&counts, timeline.as_ref()));
            saving.await?;
            if !*works {
                tracing::info!("the counts are saved again");
            }
            *works = true;
        }
    }

    /// They show that time passes, and once they come back, that the node has caught up.
    async fn write_ticks(&self) -> Infallible {
        loop {
            let ticks: Vec<_> = {
                let mut memory = self.memory();
                let counts = memory.counts.as_mut();
                counts.map_or_else(Vec::new, |counts| {
                    let new = || AnalyticsId::from_bytes(self.env.random_bytes());
                    let analytics = counts.id(new);
                    let tick = |partition| PlaybackEvent::Tick {
                        partition,
                        analytics,
                    };
                    counts.partitions().map(tick).collect()
                })
            };
            for tick in ticks {
                match tick.to_bytes() {
                    Ok(event) => self.log.offer(Topic::PlaybackEvents, tick.target(), event),
                    Err(error) => tracing::warn!(%error, "cannot write a tick"),
                }
            }
            self.env.clock.sleep(WINDOW).await;
        }
    }

    /// Decides once for each window, and never repeats a proposal. What is refused or lost now is
    /// decided again in the next window, if it is still true.
    async fn propose(&self) -> Infallible {
        let mut decided = None;
        let mut works = true;
        loop {
            self.env.clock.sleep(LOOK_EVERY).await;
            let decisions = self.decisions(&mut decided);
            if decisions.is_empty() {
                continue;
            }
            match self.propose_all(decisions).await {
                Ok(()) => works = true,
                Err(error) => {
                    if works {
                        let error = &error as &dyn Error;
                        tracing::warn!(error, "cannot change the hot list right now");
                    }
                    works = false;
                }
            }
        }
    }

    /// `decided` is the last window for which this was done.
    fn decisions(&self, decided: &mut Option<TimeWindow>) -> Vec<Decision> {
        let (hot, now) = (self.map.hot_list(), self.env.clock.now());
        let memory = self.memory();
        let Some(counts) = &memory.counts else {
            return Vec::new();
        };
        let window = counts.decided_window(now);
        if window.is_none() || window == *decided {
            return Vec::new();
        }
        *decided = window;
        counts.decisions(&hot.videos, now)
    }

    async fn propose_all(&self, decisions: Vec<Decision>) -> Result<(), StoreError> {
        let mut is_full = false;
        for Decision {
            video,
            heat,
            window,
        } in decisions
        {
            if is_full && heat == Heat::Hot {
                continue;
            }
            let request_id = RequestId::from_bytes(self.env.random_bytes());
            let change = Change::SetHot {
                video_id: video,
                heat,
                window,
            };
            match self.metadata.propose(request_id, change).await? {
                Outcome::HeatSet => tracing::info!(%video, ?heat, "changed the hot list"),
                Outcome::HotListFull => is_full = true,
                Outcome::WindowAhead => {
                    tracing::warn!(%video, ?heat, %window, "the leader's clock is far behind");
                }
                refused @ (Outcome::OutdatedWindow | Outcome::NoSuchVideo) => {
                    tracing::debug!(%video, ?heat, ?refused, "the hot list stays the same");
                }
                unexpected @ (Outcome::UploadOpened(_)
                | Outcome::VideoCommitted(_)
                | Outcome::NoSuchUpload
                | Outcome::VideoDeleted(_)
                | Outcome::ClusterMapUpdated(_)
                | Outcome::WrongEpoch(_)
                | Outcome::ProcessingStarted
                | Outcome::JobsRenewed
                | Outcome::LeaseGranted(_)
                | Outcome::LeaseRefused
                | Outcome::JobCompleted
                | Outcome::JobRequeued
                | Outcome::JobFailed
                | Outcome::LeaseOver
                | Outcome::OutputRefused) => {
                    tracing::warn!(%video, ?unexpected, "the answer fits another change");
                }
            }
        }
        Ok(())
    }

    /// The viewers of each of these videos, in the same order.
    pub fn viewers(&self, videos: &[VideoId]) -> Result<Vec<u64>, NoAnswer> {
        let now = self.env.clock.now();
        let memory = self.memory();
        let counts = memory.counts.as_ref().ok_or(NoAnswer::CatchingUp)?;
        let viewers = videos.iter().map(|video| counts.shown_viewers(*video, now));
        let viewers: Option<_> = viewers.collect();
        viewers.ok_or(NoAnswer::CatchingUp)
    }

    /// How often each segment was played, as far as it is saved. Without that limit, a crash could
    /// take back plays that somebody has already seen.
    pub async fn plays(&self, video: VideoId) -> Result<BTreeMap<u32, u64>, NoAnswer> {
        self.ask_file(move |file| file.plays(video)).await
    }

    /// The latest events of the cluster, the oldest first.
    pub fn timeline(&self) -> Result<Vec<Logged<ClusterEvent>>, NoAnswer> {
        let memory = self.memory();
        let timeline = memory.timeline.as_ref().ok_or(NoAnswer::CatchingUp)?;
        Ok(timeline.events().cloned().collect())
    }

    fn memory(&self) -> MutexGuard<'_, Memory> {
        self.memory.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
