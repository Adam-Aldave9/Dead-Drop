//! JSON bodies of the HTTP API.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{
    ChunkId, ClusterEvent, Epoch, Missing, NodeId, Planned, Processing, Progress, Quality,
    Timestamp, ToolVersion, Totals, UploadId, VersionNumber, Video, VideoId, WorkerId,
};

/// Names the [`SessionId`](crate::SessionId) of a viewer. Without it, a request is not counted.
pub const SESSION_HEADER: &str = "video-session";
/// Names the node that had the chunk, on every segment and init segment. A browser keeps them for
/// good, so there it can be the node of an earlier request.
pub const NODE_HEADER: &str = "video-node";
/// Has the [`OwnerKey`](crate::OwnerKey) of whoever uploads a video, or wants to change it later.
pub const OWNER_HEADER: &str = "video-owner-key";
/// A [`PlaybackReport`] with more events is refused.
pub const MOST_REPORTED_EVENTS: usize = 100;

/// Answers `GET /v1/limits`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limits {
    /// In bytes.
    pub largest_file: u64,
}

/// Answers `POST /v1/uploads`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenedUpload {
    pub id: UploadId,
    pub deadline: Timestamp,
    /// Every part but the last has exactly this many bytes.
    pub part_size: u32,
}

/// Answers `PUT /v1/uploads/{id}/parts/{n}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredPart {
    pub hash: ChunkId,
}

/// Sent to `POST /v1/uploads/{id}/commit`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitUpload {
    pub title: String,
    pub media_type: String,
    pub parts: Vec<ChunkId>,
}

/// Answers a commit with status 409. The client sends these parts and commits again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissingParts {
    pub missing: Vec<ChunkId>,
}

/// Answers a commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoInfo {
    pub id: VideoId,
    pub title: String,
    pub media_type: String,
    pub size: u64,
    pub created_at: Timestamp,
}

/// Answers `GET /v1/videos/{id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoDetails {
    #[serde(flatten)]
    pub video: VideoInfo,
    /// Empty if the gateway cannot find out right now.
    pub processing: Option<ProcessingStatus>,
    /// Whether the key of the request is that of the uploader. Empty if it had none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yours: Option<bool>,
}

/// How far a video is on its way to being streamed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessingStatus {
    pub state: ProcessingState,
    /// What the master playlist shows. Empty until there is something to stream.
    pub newest_version: Option<PublishedVersion>,
    /// Every size that the video gets, ready or not. Empty until the first job is done. A gateway
    /// that runs an older version leaves it out.
    #[serde(default)]
    pub planned_qualities: BTreeSet<Quality>,
    pub jobs_done: u64,
    /// Empty until the first job is done, which plans all of these.
    pub jobs: Option<u64>,
    /// Why the file cannot be processed, or why a job was given up. Others may still be running.
    pub problem: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessingState {
    /// It starts by itself once every metadata node knows how.
    NotStarted,
    Running,
    Done,
    /// Only jobs that were given up are left. `POST /v1/videos/{id}/process` repeats them.
    Failed,
    /// The file cannot be processed, and trying again does not help.
    Refused,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishedVersion {
    pub number: VersionNumber,
    pub qualities: BTreeSet<Quality>,
    pub has_sound: bool,
}

/// Sent to `POST /v1/videos/{id}/events` by a player, with its session in the header. It is sent
/// only once, because a repeated one would count every play twice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaybackReport {
    pub events: Vec<PlayerEvent>,
}

/// Segments count from 0 through the whole video, and every quality has the same ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PlayerEvent {
    /// The video began to play on a page that was just opened, or for the first time in a long while.
    /// It needs nothing to stream, because the player may play the file as it was uploaded.
    Start,
    /// The segment began to play, also if the player still had it from before.
    Play {
        segment: u32,
    },
    /// The video stood still in this segment, because what comes next had not arrived.
    Stall {
        segment: u32,
        millis: u32,
    },
    Seek {
        from: u32,
        to: u32,
    },
}

/// Answers `GET /v1/videos`, newest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoList {
    pub videos: Vec<VideoInfo>,
}

/// Answers `GET /v1/videos/{id}/analytics`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoAnalytics {
    /// How many watch right now. Empty while nobody can tell.
    pub viewers: Option<u64>,
    #[serde(flatten)]
    pub totals: Totals,
    /// By all viewers together.
    pub watched_seconds: u64,
    /// How often each segment was played, from the first one to the last. Empty while there is
    /// nothing to stream.
    pub plays: Vec<u64>,
}

/// Answers `GET /v1/cluster/viewers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HotVideoViewers {
    pub viewers: BTreeMap<VideoId, u64>,
}

/// Answers `GET /v1/cluster/events`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Timeline {
    /// The oldest comes first.
    pub events: Vec<TimelineEvent>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimelineEvent {
    pub at: Timestamp,
    pub change: ClusterEvent,
}

/// Answers `GET /v1/cluster`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterStatus {
    pub epoch: Epoch,
    /// Empty if no leader answered. The rest is then what the asked node knows by itself, which
    /// is only the cluster map.
    pub leader: Option<NodeId>,
    /// Every node on the map, in order of its number.
    pub nodes: Vec<NodeStatus>,
    /// What all nodes together lack, as far as they have said so. A node that runs an older version
    /// leaves it out.
    #[serde(default)]
    pub missing: Missing,
    /// The hot videos, and how many of their fourth and fifth copies all nodes together lack. Empty
    /// for a video while a node has not looked yet. A node that runs an older version leaves this
    /// out.
    #[serde(default)]
    pub hot_videos: BTreeMap<VideoId, Option<u64>>,
    /// The workers that the leader has heard from lately. A new leader takes a second or two to hear
    /// from all of them. A node that runs an older version leaves this out.
    #[serde(default)]
    pub workers: Vec<WorkerStatus>,
    /// Empty if the cluster has no Kafka, or if no leader answered. A node that runs an older
    /// version leaves this out.
    #[serde(default)]
    pub outbox: Option<OutboxStatus>,
}

/// The events of videos and nodes that Kafka may not have yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxStatus {
    /// An event also waits for a second or two while Kafka works.
    pub waiting: u64,
    /// The age of the oldest one that waits, by the leader's clock.
    pub oldest_millis_ago: Option<u64>,
    /// How many there was no room for, ever.
    pub dropped: u64,
}

impl ClusterStatus {
    pub fn new(epoch: Epoch, leader: Option<NodeId>, nodes: Vec<NodeStatus>) -> Self {
        // Once a node is down, others have to hold its chunks, and they count what they lack.
        let homes = nodes.iter().filter(|node| node.health != Health::Down);
        let reports = homes.filter_map(|node| node.last_check_in?.missing);
        Self {
            epoch,
            leader,
            missing: reports.sum(),
            nodes,
            hot_videos: BTreeMap::new(),
            workers: Vec::new(),
            outbox: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStatus {
    pub id: NodeId,
    pub address: String,
    pub health: Health,
    /// Empty until the node has checked in with the current leader.
    pub last_check_in: Option<CheckInStatus>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Health {
    Responding,
    /// It has not checked in for a while, 5 seconds unless a setting says otherwise.
    NotResponding,
    /// It has been silent for so long that the cluster map says so. It gets no chunks.
    Down,
    /// There is no leader, or a new one that has not heard from the node yet.
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckInStatus {
    pub millis_ago: u64,
    pub chunks: u64,
    pub bytes: u64,
    /// The chunks that it handed out in the last 10 seconds.
    pub recent_reads: u64,
    /// How far its clock is ahead of the leader's. Negative if it is behind.
    pub clock_ahead_millis: i64,
    /// Empty until the node has found out what it lacks.
    pub missing: Option<Missing>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStatus {
    pub id: WorkerId,
    /// Goes by the same limit as that of a node.
    pub health: Health,
    pub millis_ago: u64,
    pub tool: ToolVersion,
    pub jobs: Vec<WorkerJob>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerJob {
    /// If several videos have the same original, this is the title of the oldest.
    pub title: String,
    pub task: WorkerTask,
}

/// What a viewer needs to know of a [`Task`](crate::Task).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkerTask {
    Probe,
    Sound,
    Part {
        quality: Quality,
        /// Counted from 0.
        number: u32,
        /// How many parts each quality has.
        count: u32,
    },
}

/// Answers every other request that fails.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub error: String,
}

impl From<&Video> for VideoInfo {
    fn from(video: &Video) -> Self {
        Self {
            id: video.id,
            title: video.title.clone(),
            media_type: video.media_type.clone(),
            size: video.original.size(),
            created_at: video.created_at,
        }
    }
}

impl ProcessingStatus {
    pub fn new(record: Option<&Processing>) -> Self {
        let not_started = Self {
            state: ProcessingState::NotStarted,
            newest_version: None,
            planned_qualities: BTreeSet::new(),
            jobs_done: 0,
            jobs: None,
            problem: None,
        };
        let Some(record) = record else {
            return not_started;
        };
        let given_up = record.failed.values().next();
        let problem = given_up.map(|failed| failed.reason.clone());
        match &record.progress {
            Progress::Unplanned => Self {
                state: match problem {
                    Some(_) => ProcessingState::Failed,
                    None => ProcessingState::Running,
                },
                problem,
                ..not_started
            },
            Progress::Refused(reason) => Self {
                state: ProcessingState::Refused,
                problem: Some(reason.clone()),
                ..not_started
            },
            Progress::Planned(planned) => {
                let (done, all) = (planned.jobs_done(), planned.plan.job_count());
                let left = all.saturating_sub(done);
                Self {
                    state: if left == 0 {
                        ProcessingState::Done
                    } else if record.failed.len() as u64 >= left {
                        ProcessingState::Failed
                    } else {
                        ProcessingState::Running
                    },
                    newest_version: PublishedVersion::newest(planned),
                    planned_qualities: planned.plan.renditions.keys().copied().collect(),
                    jobs_done: done,
                    jobs: Some(all),
                    problem,
                }
            }
        }
    }
}

impl PublishedVersion {
    fn newest(planned: &Planned) -> Option<Self> {
        let (&number, version) = planned.versions.last_key_value()?;
        Some(Self {
            number,
            qualities: version.qualities.clone(),
            has_sound: version.has_sound,
        })
    }
}

impl Planned {
    fn jobs_done(&self) -> u64 {
        let parts = self.parts.values().map(BTreeMap::len);
        let sound = usize::from(self.sound.is_some());
        parts.sum::<usize>().saturating_add(sound) as u64
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// `web/src/api.ts` uses the same names, and no compiler compares the two.
    #[test]
    fn the_details_of_a_video_have_the_names_that_the_web_page_expects() {
        let id = VideoId::from_bytes([1; 16]);
        let details = VideoDetails {
            video: VideoInfo {
                id,
                title: "Talk".into(),
                media_type: "video/mp4".into(),
                size: 2,
                created_at: Timestamp::from_millis(3),
            },
            processing: Some(ProcessingStatus {
                state: ProcessingState::Failed,
                newest_version: Some(PublishedVersion {
                    number: VersionNumber::new(4),
                    qualities: BTreeSet::from([Quality::new(360)]),
                    has_sound: false,
                }),
                planned_qualities: BTreeSet::from([Quality::new(360), Quality::new(720)]),
                jobs_done: 5,
                jobs: Some(6),
                problem: Some("no sound".into()),
            }),
            yours: Some(true),
        };
        let expected = json!({
            "id": id,
            "title": "Talk",
            "media_type": "video/mp4",
            "size": 2,
            "created_at": 3,
            "processing": {
                "state": "failed",
                "newest_version": {"number": 4, "qualities": [360], "has_sound": false},
                "planned_qualities": [360, 720],
                "jobs_done": 5,
                "jobs": 6,
                "problem": "no sound",
            },
            "yours": true,
        });
        let json = serde_json::to_value(&details).unwrap();
        assert_eq!(json, expected);
        assert_eq!(
            serde_json::from_value::<VideoDetails>(json).unwrap(),
            details
        );
        let states = [
            (ProcessingState::NotStarted, "not_started"),
            (ProcessingState::Running, "running"),
            (ProcessingState::Done, "done"),
            (ProcessingState::Refused, "refused"),
        ];
        for (state, name) in states {
            assert_eq!(serde_json::to_value(state).unwrap(), name);
        }
    }

    #[test]
    fn a_status_from_an_older_gateway_can_be_read() {
        let json = json!({
            "state": "running",
            "newest_version": null,
            "jobs_done": 1,
            "jobs": 5,
            "problem": null,
        });
        let status: ProcessingStatus = serde_json::from_value(json).unwrap();
        assert_eq!(status.planned_qualities, BTreeSet::new());
    }

    /// `web/src/api.ts` uses the same names, and no compiler compares the two.
    #[test]
    fn a_playback_report_has_the_names_that_the_web_page_sends() {
        let sent = json!({"events": [
            {"kind": "play", "segment": 1},
            {"kind": "stall", "segment": 2, "millis": 3},
            {"kind": "seek", "from": 4, "to": 5},
        ]});
        let report = PlaybackReport {
            events: vec![
                PlayerEvent::Play { segment: 1 },
                PlayerEvent::Stall {
                    segment: 2,
                    millis: 3,
                },
                PlayerEvent::Seek { from: 4, to: 5 },
            ],
        };
        assert_eq!(serde_json::to_value(&report).unwrap(), sent);
        assert_eq!(
            serde_json::from_value::<PlaybackReport>(sent).unwrap(),
            report
        );
    }

    /// `web/src/api.ts` uses the same names, and no compiler compares the two.
    #[test]
    fn a_cluster_status_has_the_names_that_the_web_page_expects() {
        let node = |id, health, last_check_in| NodeStatus {
            id: NodeId::new(id),
            address: format!("node-{id}:7000"),
            health,
            last_check_in,
        };
        let last_check_in = CheckInStatus {
            millis_ago: 1,
            chunks: 2,
            bytes: 3,
            recent_reads: 4,
            clock_ahead_millis: -5,
            missing: Some(Missing { copies: 6, lost: 7 }),
        };
        let job = |task| WorkerJob {
            title: "Talk".into(),
            task,
        };
        let part = WorkerTask::Part {
            quality: Quality::new(360),
            number: 8,
            count: 9,
        };
        let worker = WorkerStatus {
            id: WorkerId::from_bytes([10; 16]),
            health: Health::Responding,
            millis_ago: 11,
            tool: ToolVersion::new("ffmpeg"),
            jobs: vec![job(WorkerTask::Probe), job(WorkerTask::Sound), job(part)],
        };
        let hot_videos = [(11, Some(12)), (13, None)];
        let status = ClusterStatus {
            hot_videos: hot_videos
                .map(|(byte, missing)| (VideoId::from_bytes([byte; 16]), missing))
                .into(),
            workers: vec![worker],
            outbox: Some(OutboxStatus {
                waiting: 14,
                oldest_millis_ago: Some(15),
                dropped: 16,
            }),
            ..ClusterStatus::new(
                Epoch::new(3),
                Some(NodeId::new(1)),
                vec![
                    node(1, Health::Responding, Some(last_check_in)),
                    node(2, Health::NotResponding, None),
                    node(3, Health::Unknown, None),
                    node(4, Health::Down, None),
                ],
            )
        };
        let last_check_in = json!({
            "millis_ago": 1,
            "chunks": 2,
            "bytes": 3,
            "recent_reads": 4,
            "clock_ahead_millis": -5,
            "missing": {"copies": 6, "lost": 7},
        });
        let node = |id, health, last_check_in| {
            json!({
                "id": id,
                "address": format!("node-{id}:7000"),
                "health": health,
                "last_check_in": last_check_in,
            })
        };
        let expected = json!({
            "epoch": 3,
            "leader": 1,
            "nodes": [
                node(1, "responding", last_check_in),
                node(2, "not_responding", json!(null)),
                node(3, "unknown", json!(null)),
                node(4, "down", json!(null)),
            ],
            "missing": {"copies": 6, "lost": 7},
            "hot_videos": {"0b".repeat(16): 12, "0d".repeat(16): null},
            "workers": [{
                "id": "0a".repeat(16),
                "health": "responding",
                "millis_ago": 11,
                "tool": "ffmpeg",
                "jobs": [
                    {"title": "Talk", "task": {"kind": "probe"}},
                    {"title": "Talk", "task": {"kind": "sound"}},
                    {
                        "title": "Talk",
                        "task": {"kind": "part", "quality": 360, "number": 8, "count": 9},
                    },
                ],
            }],
            "outbox": {"waiting": 14, "oldest_millis_ago": 15, "dropped": 16},
        });
        assert_eq!(serde_json::to_value(&status).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<ClusterStatus>(expected).unwrap(),
            status
        );
    }

    #[test]
    fn what_analytics_counts_has_the_names_that_the_web_page_reads() {
        let video = VideoId::from_bytes([11; 16]);
        let viewers = HotVideoViewers {
            viewers: BTreeMap::from([(video, 12)]),
        };
        let expected = json!({"viewers": {"0b".repeat(16): 12}});
        assert_eq!(serde_json::to_value(&viewers).unwrap(), expected);
        let analytics = VideoAnalytics {
            viewers: None,
            totals: Totals {
                views: 2,
                stalls: 1,
                stalled_millis: 400,
            },
            watched_seconds: 18,
            plays: vec![3, 0],
        };
        let expected = json!({
            "viewers": null, "views": 2, "stalls": 1, "stalled_millis": 400, "watched_seconds": 18,
            "plays": [3, 0],
        });
        assert_eq!(serde_json::to_value(&analytics).unwrap(), expected);
        let report = PlaybackReport {
            events: vec![PlayerEvent::Start],
        };
        let expected = json!({"events": [{"kind": "start"}]});
        assert_eq!(serde_json::to_value(&report).unwrap(), expected);

        let node = NodeId::new(3);
        let changes = [
            (ClusterEvent::NodeAdded { node }, "node_added"),
            (ClusterEvent::NodeDown { node }, "node_down"),
            (ClusterEvent::NodeBack { node }, "node_back"),
            (ClusterEvent::DiskReplaced { node }, "disk_replaced"),
            (ClusterEvent::VideoHot { video }, "video_hot"),
            (ClusterEvent::VideoCool { video }, "video_cool"),
        ];
        for (change, name) in changes {
            let timeline = Timeline {
                events: vec![TimelineEvent {
                    at: Timestamp::from_millis(7),
                    change,
                }],
            };
            let about = if name.starts_with("video") {
                json!({"video": "0b".repeat(16)})
            } else {
                json!({"node": 3})
            };
            let expected = json!({"events": [{"at": 7, "change": {name: about}}]});
            assert_eq!(serde_json::to_value(&timeline).unwrap(), expected);
        }
    }

    #[test]
    fn an_older_node_says_nothing_about_workers_and_hot_videos() {
        let answer = json!({"epoch": 3, "leader": 1, "nodes": []});
        let status: ClusterStatus = serde_json::from_value(answer).unwrap();
        assert_eq!(status.workers, []);
        assert_eq!(status.hot_videos, BTreeMap::new());
        assert_eq!(status.outbox, None);
    }

    #[test]
    fn what_a_lost_node_lacked_is_not_counted_any_more() {
        let node = |health, missing: Option<(u64, u64)>| NodeStatus {
            id: NodeId::new(1),
            address: String::new(),
            health,
            last_check_in: Some(CheckInStatus {
                millis_ago: 0,
                chunks: 0,
                bytes: 0,
                recent_reads: 0,
                clock_ahead_millis: 0,
                missing: missing.map(|(copies, lost)| Missing { copies, lost }),
            }),
        };
        let nodes = vec![
            node(Health::Responding, Some((1, 0))),
            node(Health::NotResponding, Some((20, 10))),
            node(Health::Unknown, Some((300, 100))),
            node(Health::Down, Some((4_000, 1_000))),
            node(Health::Responding, None),
        ];
        let status = ClusterStatus::new(Epoch::new(1), None, nodes);
        let expected = Missing {
            copies: 321,
            lost: 110,
        };
        assert_eq!(status.missing, expected);
        assert_eq!(ClusterStatus::default().missing, Missing::default());
    }
}
