use std::{fmt, str::FromStr};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::Timestamp;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("an ID must be {expected} lower-case hex digits")]
pub struct InvalidId {
    expected: usize,
}

/// Bytes that are written as lower-case hex digits.
macro_rules! hex {
    ($(#[$doc:meta])* $name:ident, $bytes:literal) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name([u8; $bytes]);

        impl $name {
            pub const fn from_bytes(bytes: [u8; $bytes]) -> Self {
                Self(bytes)
            }

            pub const fn as_bytes(&self) -> &[u8; $bytes] {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
            }
        }

        impl FromStr for $name {
            type Err = InvalidId;

            fn from_str(text: &str) -> Result<Self, Self::Err> {
                parse_hex(text).map(Self)
            }
        }
    };
}

macro_rules! id {
    ($(#[$doc:meta])* $name:ident, $bytes:literal) => {
        hex!($(#[$doc])* $name, $bytes);

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({self})", stringify!($name))
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(self)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                deserializer.deserialize_str(HexVisitor).map(Self)
            }
        }
    };
}

id!(
    /// The BLAKE3 hash of a chunk's bytes.
    ChunkId,
    32
);
id!(
    /// The BLAKE3 hash of an object's chunk list.
    ObjectId,
    32
);
id!(VideoId, 16);
id!(UploadId, 16);
id!(
    /// Stays the same when a request is retried, so that it is applied once.
    RequestId,
    16
);

id!(
    /// Picked at random each time a worker starts.
    WorkerId,
    16
);

id!(
    /// One viewer. Picked at random each time the page loads, and stored nowhere.
    SessionId,
    16
);

id!(
    /// Picked at random each time the analytics node starts.
    AnalyticsId,
    16
);

id!(
    /// The BLAKE3 hash of a job's input, type, settings and tool version.
    JobId,
    32
);

id!(
    /// Names one disk's copy of the metadata, and is the node's ID in Raft. A node that loses
    /// its disk returns with a new one.
    InstanceId,
    16
);

id!(
    /// Names the cluster in its events. One that has lost its metadata gets a new ID, because the
    /// positions in its log start again.
    ClusterId,
    16
);

hex!(
    /// Whoever has it may delete the video. It has no JSON form and its debug output hides it,
    /// because only its hash may be stored or logged.
    OwnerKey,
    16
);

impl fmt::Debug for OwnerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OwnerKey(hidden)")
    }
}

id!(
    /// The BLAKE3 hash of an [`OwnerKey`].
    OwnerHash,
    32
);

/// Behind a feature, because a node's number must never pass for its instance.
#[cfg(feature = "testing")]
impl From<u64> for InstanceId {
    fn from(number: u64) -> Self {
        Self(u128::from(number).to_be_bytes())
    }
}

macro_rules! number {
    ($(#[$attribute:meta])* $name:ident) => {
        $(#[$attribute])*
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(u64);

        impl $name {
            pub const fn new(number: u64) -> Self {
                Self(number)
            }

            pub const fn get(self) -> u64 {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }
    };
}

number!(
    /// A node's place in the cluster. It outlives the node's disk, so chunks keep their homes.
    NodeId
);
number!(
    /// The version of the cluster map.
    #[derive(Default)]
    Epoch
);

number!(
    /// The index of an entry in the metadata log.
    #[derive(Default)]
    LogPosition
);

number!(
    /// Proves that a worker may report a job. All jobs share one counter, so that no number is ever
    /// used twice.
    #[derive(Default)]
    LeaseToken
);
number!(
    /// Counts what has been published of one original, from 1.
    #[derive(Default)]
    VersionNumber
);

number!(
    /// Ten seconds in which viewers are counted. A later one has a higher number.
    #[derive(Default)]
    TimeWindow
);

number!(
    /// Which commands and fields of the metadata log a version of Reel knows. It goes up whenever
    /// there are new ones, because an older node stops at an entry that it cannot read.
    #[derive(Default)]
    CommandSet
);

number!(
    /// A part of a topic, counted from 0.
    Partition
);
number!(
    /// The place of an event in its partition, counted from 0.
    #[derive(Default)]
    Offset
);

macro_rules! next {
    ($($name:ident)*) => {
        $(impl $name {
            pub const fn next(self) -> Self {
                Self(self.0.saturating_add(1))
            }
        })*
    };
}

next!(Epoch LeaseToken Offset VersionNumber);

impl TimeWindow {
    const MILLIS: u64 = 10_000;

    /// The one that this time is in.
    pub const fn of(time: Timestamp) -> Self {
        Self(time.as_millis() / Self::MILLIS)
    }
}

impl CommandSet {
    /// The commands for jobs, and the first job of a new video.
    pub const JOBS: Self = Self(1);
    /// The command that gives waiting jobs to newer tools.
    pub const RENEWED_JOBS: Self = Self(2);
    /// The command that turns a video hot or cool.
    pub const HOT_VIDEOS: Self = Self(3);
    /// The command that says which events have been published.
    pub const PUBLISHED_EVENTS: Self = Self(4);
    /// The owner of a new video.
    pub const OWNERS: Self = Self(5);
    pub const NEWEST: Self = Self::OWNERS;
}

impl ChunkId {
    pub fn of(data: &[u8]) -> Self {
        Self(blake3::hash(data).into())
    }
}

impl OwnerHash {
    pub fn of(key: &OwnerKey) -> Self {
        Self(blake3::hash(&key.0).into())
    }
}

fn parse_hex<const N: usize>(text: &str) -> Result<[u8; N], InvalidId> {
    let invalid = InvalidId { expected: N * 2 };
    if text.len() != N * 2 {
        return Err(invalid);
    }
    let mut bytes = [0; N];
    let (pairs, _) = text.as_bytes().as_chunks::<2>();
    for (byte, [high, low]) in bytes.iter_mut().zip(pairs) {
        let (Some(high), Some(low)) = (digit(*high), digit(*low)) else {
            return Err(invalid);
        };
        *byte = high << 4 | low;
    }
    Ok(bytes)
}

fn digit(character: u8) -> Option<u8> {
    match character {
        b'0'..=b'9' => Some(character - b'0'),
        b'a'..=b'f' => Some(character - b'a' + 10),
        _ => None,
    }
}

struct HexVisitor<const N: usize>;

impl<const N: usize> de::Visitor<'_> for HexVisitor<N> {
    type Value = [u8; N];

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} lower-case hex digits", N * 2)
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<Self::Value, E> {
        parse_hex(text).map_err(E::custom)
    }
}
