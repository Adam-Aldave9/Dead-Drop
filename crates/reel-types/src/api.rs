//! JSON bodies of the HTTP API.

use serde::{Deserialize, Serialize};

use crate::{ChunkId, Epoch, Missing, NodeId, Timestamp, UploadId, Video, VideoId};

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

/// Answers a commit and `GET /v1/videos/{id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoInfo {
    pub id: VideoId,
    pub title: String,
    pub media_type: String,
    pub size: u64,
    pub created_at: Timestamp,
}

/// Answers `GET /v1/videos`, newest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoList {
    pub videos: Vec<VideoInfo>,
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

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// `web/src/api.ts` uses the same names, and no compiler compares the two.
    #[test]
    fn a_cluster_status_has_the_names_that_the_web_page_expects() {
        let node = |id, health, last_check_in| NodeStatus {
            id: NodeId::new(id),
            address: format!("reeld-{id}:7000"),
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
        let status = ClusterStatus::new(
            Epoch::new(3),
            Some(NodeId::new(1)),
            vec![
                node(1, Health::Responding, Some(last_check_in)),
                node(2, Health::NotResponding, None),
                node(3, Health::Unknown, None),
                node(4, Health::Down, None),
            ],
        );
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
                "address": format!("reeld-{id}:7000"),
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
        });
        assert_eq!(serde_json::to_value(status).unwrap(), expected);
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
