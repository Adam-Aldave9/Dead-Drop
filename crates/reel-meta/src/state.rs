mod heat;
mod outbox;
mod work;

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use reel_types::{
    ClusterEvent, ClusterMap, Command, Entry, Epoch, Heat, HotList, Job, JobId, LeaseToken,
    LogPosition, MapChange, Node, NodeId, NodeState, Object, ObjectId, Outcome, Processing,
    RequestId, TimeWindow, Timestamp, Upload, UploadId, Video, VideoEvent, VideoId,
};
use serde::{Deserialize, Serialize};

use heat::HotVideos;
pub use outbox::{LogEvent, Outbox};
use work::Work;
pub use work::{JobState, Lease, QueuedJob};

const REQUEST_MEMORY: Duration = Duration::from_secs(12 * 60 * 60);

/// Everything that the log has decided so far. Snapshots store it as JSON.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    /// The latest time in any entry, so a slow clock cannot turn time back.
    now: Timestamp,
    uploads: BTreeMap<UploadId, UploadState>,
    videos: BTreeMap<VideoId, Arc<Video>>,
    answers: BTreeMap<RequestId, Answer>,
    cluster_map: ClusterMap,
    /// The last change to a video, to what was made of it or to the hot videos. Snapshots from
    /// before milestone 3 do not have it.
    #[serde(default)]
    last_video_change: LogPosition,
    /// Snapshots from before milestone 4 do not have it.
    #[serde(default)]
    work: Work,
    /// Snapshots from before milestone 5 do not have it.
    #[serde(default)]
    heat: HotVideos,
    /// Snapshots from before milestone 5 do not have it.
    #[serde(default)]
    outbox: Outbox,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct UploadState {
    deadline: Timestamp,
    video: Option<VideoId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Answer {
    outcome: Outcome,
    kept_until: Timestamp,
}

/// Gives the same result on every node, so it uses nothing but its arguments. `position` is that of
/// the entry.
pub fn apply(state: &mut State, position: LogPosition, entry: Entry) -> Outcome {
    state.advance(entry.proposed_at);
    if let Some(answer) = state.answers.get(&entry.request_id) {
        return answer.outcome.clone();
    }
    let outcome = match entry.command {
        Command::OpenUpload {
            upload_id,
            deadline,
        } => state.open_upload(upload_id, deadline),
        Command::CommitVideo {
            upload_id,
            video_id,
            title,
            media_type,
            object,
            first_job,
            owner,
        } => {
            let video = Video {
                id: video_id,
                title,
                media_type,
                created_at: state.now,
                original: object,
                owner,
            };
            state.commit_video(position, upload_id, video, first_job)
        }
        Command::DeleteVideo { video_id } => state.delete_video(position, video_id),
        Command::GrantLease {
            job_id,
            worker,
            deadline,
        } => state.work.grant(state.now, job_id, worker, deadline),
        Command::CompleteJob {
            job_id,
            token,
            output,
            next_jobs,
        } => {
            let at = (position, state.now);
            let outbox = &mut state.outbox;
            let work = &mut state.work;
            let outcome = work.complete(at, job_id, token, output, next_jobs, outbox);
            if outcome == Outcome::JobCompleted {
                state.last_video_change = position;
            }
            outcome
        }
        Command::RequeueJob {
            job_id,
            token,
            reason,
            not_before,
        } => {
            let at = (position, state.now);
            let outbox = &mut state.outbox;
            let work = &mut state.work;
            let outcome = work.requeue(at, job_id, token, reason, not_before, outbox);
            if outcome == Outcome::JobFailed {
                state.last_video_change = position;
            }
            outcome
        }
        Command::StartProcessing {
            original,
            first_job,
        } => state.start_processing(position, original, first_job),
        Command::RenewJobs { tool, jobs } => {
            state.work.renew(&tool, jobs);
            Outcome::JobsRenewed
        }
        Command::UpdateClusterMap { epoch, change } => {
            state.update_cluster_map(position, epoch, change)
        }
        Command::SetHot {
            video_id,
            heat,
            window,
        } => state.set_hot(position, video_id, heat, window),
        // A repeat has no further effect, and there can be one mark for every second.
        Command::MarkPublished { cluster, through } => return state.outbox.mark(cluster, through),
    };
    let answer = Answer {
        outcome: outcome.clone(),
        kept_until: state.now.saturating_add(REQUEST_MEMORY),
    };
    state.answers.insert(entry.request_id, answer);
    outcome
}

impl State {
    pub fn now(&self) -> Timestamp {
        self.now
    }

    pub fn video(&self, id: VideoId) -> Option<Arc<Video>> {
        self.videos.get(&id).cloned()
    }

    pub fn videos(&self) -> Vec<Arc<Video>> {
        self.videos.values().cloned().collect()
    }

    /// `now` is the reader's own clock, because no entry may have arrived for a while.
    pub fn upload(&self, id: UploadId, now: Timestamp) -> Option<Upload> {
        let deadline = self.uploads.get(&id)?.deadline;
        (deadline > now.max(self.now)).then_some(Upload { id, deadline })
    }

    pub fn cluster_map(&self) -> &ClusterMap {
        &self.cluster_map
    }

    /// `None` if there is no such video, or if its processing has not started.
    pub fn processing(&self, id: VideoId) -> Option<Arc<Processing>> {
        let original = self.videos.get(&id)?.original.id();
        self.work.record(original).cloned()
    }

    /// One for each original, however many videos share it.
    pub fn all_processing(&self) -> Vec<Arc<Processing>> {
        self.work.records().cloned().collect()
    }

    /// An original whose processing has not started. Videos from before milestone 4 have one.
    pub fn unprocessed(&self) -> Option<ObjectId> {
        let mut originals = self.videos.values().map(|video| video.original.id());
        originals.find(|original| self.work.record(*original).is_none())
    }

    /// The jobs that are waiting or running.
    pub fn jobs(&self) -> impl Iterator<Item = &QueuedJob> {
        self.work.queue()
    }

    /// `None` if the job is done or given up, as well as if there never was one.
    pub fn job(&self, id: JobId) -> Option<&QueuedJob> {
        self.work.queued(id)
    }

    /// `None` if the lease is over.
    pub fn leased(&self, token: LeaseToken) -> Option<(&QueuedJob, Lease)> {
        self.jobs().find_map(|queued| {
            let mut leases = queued.state.leases();
            let lease = leases.find(|lease| lease.token == token)?;
            Some((queued, lease))
        })
    }

    /// What this request got, if it was made in the last 12 hours.
    pub fn answer(&self, id: RequestId) -> Option<&Outcome> {
        self.answers.get(&id).map(|answer| &answer.outcome)
    }

    pub fn original(&self, id: ObjectId) -> Option<&Object> {
        let mut originals = self.videos.values().map(|video| &video.original);
        originals.find(|original| original.id() == id)
    }

    /// Of all the videos that share it.
    pub fn oldest_video_of(&self, original: ObjectId) -> Option<&Arc<Video>> {
        let videos = self.videos.values();
        let sharing = videos.filter(|video| video.original.id() == original);
        sharing.min_by_key(|video| (video.created_at, video.id))
    }

    pub fn last_video_change(&self) -> LogPosition {
        self.last_video_change
    }

    pub fn hot_list(&self) -> HotList {
        self.heat.list()
    }

    /// What was made of each hot video. `None` if its processing has not started.
    pub fn hot_processing(&self) -> BTreeMap<VideoId, Option<Arc<Processing>>> {
        let hot = self.heat.hot();
        hot.map(|id| (id, self.processing(id))).collect()
    }

    pub fn outbox(&self) -> &Outbox {
        &self.outbox
    }

    #[cfg(feature = "sim")]
    pub(crate) fn forget_answer(&mut self, request_id: RequestId) {
        self.answers.remove(&request_id);
    }

    #[cfg(feature = "sim")]
    pub(crate) fn count_tokens_of(&mut self, job_id: JobId) {
        self.work.count_tokens_of(job_id);
    }

    #[cfg(feature = "sim")]
    pub(crate) fn end_leases_of(&mut self, job_id: JobId) {
        self.work.end_leases_of(job_id);
    }

    fn advance(&mut self, proposed_at: Timestamp) {
        let now = self.now.max(proposed_at);
        self.now = now;
        self.uploads.retain(|_, upload| upload.deadline > now);
        self.answers.retain(|_, answer| answer.kept_until >= now);
    }

    fn open_upload(&mut self, id: UploadId, deadline: Timestamp) -> Outcome {
        if deadline > self.now {
            let upload = UploadState {
                deadline,
                video: None,
            };
            self.uploads.insert(id, upload);
        }
        Outcome::UploadOpened(Upload { id, deadline })
    }

    fn commit_video(
        &mut self,
        position: LogPosition,
        upload_id: UploadId,
        video: Video,
        first_job: Option<Job>,
    ) -> Outcome {
        let Some(upload) = self.uploads.get_mut(&upload_id) else {
            return Outcome::NoSuchUpload;
        };
        if let Some(committed) = upload.video {
            return Outcome::VideoCommitted(committed);
        }
        let id = video.id;
        upload.video = Some(id);
        let original = video.original.id();
        self.videos.insert(id, Arc::new(video));
        if let Some(first_job) = first_job.filter(|_| self.work.record(original).is_none()) {
            self.work.start(position, original, first_job);
        }
        self.last_video_change = position;
        let saved = VideoEvent::Saved {
            video: id,
            original,
        };
        self.outbox.add((position, self.now), saved);
        Outcome::VideoCommitted(id)
    }

    /// The upload still remembers the video, so repeating its commit does not bring it back.
    fn delete_video(&mut self, position: LogPosition, id: VideoId) -> Outcome {
        let Some(video) = self.videos.remove(&id) else {
            return Outcome::NoSuchVideo;
        };
        if !self.is_used(video.original.id()) {
            self.work.forget(video.original.id());
        }
        let at = (position, self.now);
        self.outbox.add(at, VideoEvent::Deleted { video: id });
        if self.heat.forget(position, id) {
            self.outbox.add(at, ClusterEvent::VideoCool { video: id });
        }
        self.last_video_change = position;
        Outcome::VideoDeleted(id)
    }

    fn start_processing(
        &mut self,
        position: LogPosition,
        original: ObjectId,
        first_job: Job,
    ) -> Outcome {
        if !self.is_used(original) {
            return Outcome::NoSuchVideo;
        }
        if self.work.start(position, original, first_job) {
            self.last_video_change = position;
        }
        Outcome::ProcessingStarted
    }

    /// Raises the version of the list of live chunks if a video turns hot or cool. No node would
    /// otherwise learn how many copies its chunks need.
    fn set_hot(
        &mut self,
        position: LogPosition,
        video: VideoId,
        heat: Heat,
        window: TimeWindow,
    ) -> Outcome {
        if !self.videos.contains_key(&video) {
            return Outcome::NoSuchVideo;
        }
        let before = self.heat.version();
        let outcome = self.heat.set(position, video, heat, window);
        if self.heat.version() != before {
            self.last_video_change = position;
            let event = match heat {
                Heat::Hot => ClusterEvent::VideoHot { video },
                Heat::Cool => ClusterEvent::VideoCool { video },
            };
            self.outbox.add((position, self.now), event);
        }
        outcome
    }

    fn is_used(&self, original: ObjectId) -> bool {
        let mut videos = self.videos.values();
        videos.any(|video| video.original.id() == original)
    }

    fn update_cluster_map(
        &mut self,
        position: LogPosition,
        based_on: Epoch,
        change: MapChange,
    ) -> Outcome {
        let map = &mut self.cluster_map;
        if based_on != map.epoch {
            return Outcome::WrongEpoch(map.epoch);
        }
        match change {
            MapChange::SetNode { node_id, node } => {
                for event in node_events(node_id, map.nodes.get(&node_id), &node) {
                    self.outbox.add((position, self.now), event);
                }
                map.nodes.insert(node_id, node);
            }
        }
        map.epoch = map.epoch.next();
        Outcome::ClusterMapUpdated(map.epoch)
    }
}

/// Another address, capacity or version of Reel is no event.
fn node_events(
    node: NodeId,
    before: Option<&Node>,
    after: &Node,
) -> impl Iterator<Item = ClusterEvent> + use<> {
    let events = match before {
        None => [Some(ClusterEvent::NodeAdded { node }), None],
        Some(before) => {
            let has_new_disk = before.instance_id != after.instance_id;
            let turned = match (before.state, after.state) {
                (NodeState::Up, NodeState::Up) | (NodeState::Down, NodeState::Down) => None,
                (NodeState::Up, NodeState::Down) => Some(ClusterEvent::NodeDown { node }),
                (NodeState::Down, NodeState::Up) => Some(ClusterEvent::NodeBack { node }),
            };
            [
                has_new_disk.then_some(ClusterEvent::DiskReplaced { node }),
                turned,
            ]
        }
    };
    events.into_iter().flatten()
}
