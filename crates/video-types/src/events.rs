//! What happens in the cluster, and the log that carries it. Nothing that has to be correct may
//! wait for an event.

use std::fmt;

use bytes::Bytes;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{
    AnalyticsId, ClusterId, LogPosition, NodeId, ObjectId, Offset, Partition, Quality, Reply,
    SessionId, Timestamp, VersionNumber, VideoId,
};

/// Kafka, or what stands in for it in a simulation.
pub trait EventLog: Send + Sync {
    /// Never waits. The event may be lost.
    fn offer(&self, topic: Topic, to: Target, event: Bytes);

    /// Answers once the log has stored the event. After an error, it may be stored all the same.
    /// Only events that are published one after another are sure to keep their order.
    fn publish(&self, topic: Topic, to: Target, event: Bytes) -> Reply<'_, ()>;

    fn partitions(&self, topic: Topic) -> Reply<'_, Vec<Partition>>;

    /// Waits until there are events from `from` on, however long that takes, and returns the first
    /// of them. If the log does not have that offset, it starts with the oldest event that it has.
    /// A caller that stops waiting misses nothing.
    fn read(&self, topic: Topic, partition: Partition, from: Offset) -> Reply<'_, Vec<Record>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Topic {
    PlaybackEvents,
    VideoLifecycle,
    ClusterEvents,
}

impl Topic {
    pub const ALL: [Self; 3] = [
        Self::PlaybackEvents,
        Self::VideoLifecycle,
        Self::ClusterEvents,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::PlaybackEvents => "playback.events",
            Self::VideoLifecycle => "video.lifecycle",
            Self::ClusterEvents => "cluster.events",
        }
    }

    /// How many a new log gets. Only one partition keeps all its events in order.
    pub const fn partition_count(self) -> u64 {
        match self {
            Self::PlaybackEvents => 8,
            Self::VideoLifecycle | Self::ClusterEvents => 1,
        }
    }
}

impl fmt::Display for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// All events with the same key go to the same partition.
    Key(String),
    Partition(Partition),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub offset: Offset,
    /// When the log stored the event, by its own clock.
    pub time: Timestamp,
    pub event: Bytes,
}

/// An event as its topic carries it: in JSON, with a version number.
pub trait Event: Serialize + DeserializeOwned {
    const TOPIC: Topic;
    /// Raise it when something gets another meaning. Readers skip events that they do not know, so
    /// new kinds of events and new fields need no new version.
    const VERSION: u32;

    fn target(&self) -> Target;

    fn to_bytes(&self) -> Result<Bytes, InvalidEvent> {
        let version = Self::VERSION;
        let envelope = Envelope {
            version,
            event: self,
        };
        Ok(serde_json::to_vec(&envelope)?.into())
    }

    /// A reader skips an event that fails here, and counts it.
    fn from_bytes(bytes: &[u8]) -> Result<Self, InvalidEvent> {
        let Envelope { version, event } = serde_json::from_slice(bytes)?;
        if version == Self::VERSION {
            Ok(event)
        } else {
            Err(InvalidEvent::OtherVersion(version))
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Envelope<E> {
    version: u32,
    event: E,
}

#[derive(Debug, thiserror::Error)]
pub enum InvalidEvent {
    #[error("the event is not JSON of the expected form")]
    Json(#[from] serde_json::Error),
    #[error("version {0} of the event is unknown")]
    OtherVersion(u32),
}

/// Segments count from 0 through the whole video. All its sizes share the same numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlaybackEvent {
    /// A gateway has sent a segment of the picture. Sending the same one again is another event.
    SegmentSent {
        video: VideoId,
        session: SessionId,
        segment: u32,
        quality: Quality,
        /// The one that had the chunk.
        node: NodeId,
    },
    /// The player shows the segment, perhaps from its own memory.
    SegmentPlayed {
        video: VideoId,
        session: SessionId,
        segment: u32,
    },
    /// Somebody began to watch the video, which counts as a view.
    Started { video: VideoId, session: SessionId },
    Stall {
        video: VideoId,
        session: SessionId,
        segment: u32,
        millis: u32,
    },
    Seek {
        video: VideoId,
        session: SessionId,
        from: u32,
        to: u32,
    },
    /// A gateway began to send the file to somebody who saves it. Nobody knows who, because a plain
    /// link cannot name a session.
    Downloaded { video: VideoId },
    /// Shows that time passes, even if nobody watches anything.
    Tick {
        partition: Partition,
        analytics: AnalyticsId,
    },
}

impl Event for PlaybackEvent {
    const TOPIC: Topic = Topic::PlaybackEvents;
    const VERSION: u32 = 1;

    fn target(&self) -> Target {
        match self {
            Self::SegmentSent { video, .. }
            | Self::SegmentPlayed { video, .. }
            | Self::Started { video, .. }
            | Self::Stall { video, .. }
            | Self::Seek { video, .. }
            | Self::Downloaded { video } => Target::Key(video.to_string()),
            Self::Tick { partition, .. } => Target::Partition(*partition),
        }
    }
}

/// An event that comes from an entry of the metadata log. It can arrive more than once, so readers
/// skip every number that is not above the highest one that they have seen of the same cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Logged<E> {
    pub cluster: ClusterId,
    pub number: EventNumber,
    /// The time of the entry. The event may reach its topic much later.
    pub at: Timestamp,
    pub change: E,
}

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct EventNumber {
    pub position: LogPosition,
    /// Counts the events of the same entry, from 0.
    pub place: u32,
}

/// Several videos can share an original and all that is made of it. What happens to that therefore
/// names the original.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoEvent {
    Saved {
        video: VideoId,
        original: ObjectId,
    },
    VersionPublished {
        original: ObjectId,
        version: VersionNumber,
    },
    /// The file cannot be processed, or one of its jobs was given up.
    ProcessingFailed {
        original: ObjectId,
    },
    Deleted {
        video: VideoId,
    },
}

impl Event for Logged<VideoEvent> {
    const TOPIC: Topic = Topic::VideoLifecycle;
    const VERSION: u32 = 1;

    fn target(&self) -> Target {
        Target::Key(match self.change {
            VideoEvent::Saved { video, .. } | VideoEvent::Deleted { video } => video.to_string(),
            VideoEvent::VersionPublished { original, .. }
            | VideoEvent::ProcessingFailed { original } => original.to_string(),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterEvent {
    NodeAdded {
        node: NodeId,
    },
    NodeDown {
        node: NodeId,
    },
    NodeBack {
        node: NodeId,
    },
    /// The node has lost everything that it stored.
    DiskReplaced {
        node: NodeId,
    },
    VideoHot {
        video: VideoId,
    },
    VideoCool {
        video: VideoId,
    },
}

impl Event for Logged<ClusterEvent> {
    const TOPIC: Topic = Topic::ClusterEvents;
    const VERSION: u32 = 1;

    fn target(&self) -> Target {
        Target::Key(match self.change {
            ClusterEvent::NodeAdded { node }
            | ClusterEvent::NodeDown { node }
            | ClusterEvent::NodeBack { node }
            | ClusterEvent::DiskReplaced { node } => node.to_string(),
            ClusterEvent::VideoHot { video } | ClusterEvent::VideoCool { video } => {
                video.to_string()
            }
        })
    }
}
