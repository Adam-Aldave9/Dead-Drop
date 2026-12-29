import { get, type Video } from "../api";

/** A node answers in one second, even if it finds no leader. */
const CLUSTER_TIME_LIMIT = 2_000;

/** `ClusterStatus` in `crates/video-types/src/api.rs`. */
export type ClusterStatus = {
  epoch: number;
  leader: number | null;
  nodes: NodeStatus[];
  missing: Missing;
  /**
   * How many extra copies of each hot video are missing, by its ID. It is `null` while a node has
   * not looked yet. A gateway that runs an older version leaves all of it out.
   */
  hot_videos?: Record<string, number | null>;
  /**
   * It is `null` while nobody publishes events or no leader answers. A gateway that runs an older
   * version leaves it out.
   */
  outbox?: Outbox | null;
  /** A gateway that runs an older version leaves it out. */
  workers?: WorkerStatus[];
};

/** How many events wait for Kafka, and how many were dropped because too many waited. */
export type Outbox = { waiting: number; oldest_millis_ago: number | null; dropped: number };

/** `lost` is the part of the copies that no other node can supply. */
export type Missing = { copies: number; lost: number };

export type Health = "responding" | "not_responding" | "down" | "unknown";

export type WorkerStatus = {
  id: string;
  health: Health;
  millis_ago: number;
  tool: string;
  jobs: WorkerJob[];
};

/** `title` is that of the video. */
export type WorkerJob = { title: string; task: WorkerTask };

/** Parts count from 0. */
export type WorkerTask =
  | { kind: "probe" }
  | { kind: "sound" }
  | { kind: "part"; quality: number; number: number; count: number };

export type NodeStatus = {
  id: number;
  address: string;
  health: Health;
  last_check_in: {
    millis_ago: number;
    chunks: number;
    bytes: number;
    recent_reads: number;
    clock_ahead_millis: number;
    missing: Missing | null;
  } | null;
};

/** `ClusterEvent` in `crates/video-types/src/events.rs`. */
export type ClusterEvent =
  | { node_added: { node: number } }
  | { node_down: { node: number } }
  | { node_back: { node: number } }
  | { disk_replaced: { node: number } }
  | { video_hot: { video: string } }
  | { video_cool: { video: string } };

/** `Timeline` in `crates/video-types/src/api.rs`. The oldest event comes first. */
export type Timeline = { events: { at: number; change: ClusterEvent }[] };

export function listVideos() {
  return get<{ videos: Video[] }>("/v1/videos");
}

export function showCluster() {
  return get<ClusterStatus>("/v1/cluster", CLUSTER_TIME_LIMIT);
}

/** How many watch each hot video, by its ID. */
export function showViewers() {
  return get<{ viewers: Record<string, number> }>("/v1/cluster/viewers");
}

export function showTimeline() {
  return get<Timeline>("/v1/cluster/events");
}
