const TIME_LIMIT = 10_000;
/** A node answers in one second, even if it finds no leader. */
const CLUSTER_TIME_LIMIT = 2_000;

export const SESSION_HEADER = "Reel-Session";
/** Stands for one viewer, and is stored nowhere. The server counts no request without it. */
export const SESSION = Array.from(crypto.getRandomValues(new Uint8Array(16)), (byte) =>
  byte.toString(16).padStart(2, "0"),
).join("");

/** `VideoInfo` in `crates/reel-types/src/api.rs`. */
export type Video = {
  id: string;
  title: string;
  media_type: string;
  size: number;
  created_at: number;
};

/** `VideoDetails` in the same file. The rest is `null` if the gateway cannot find out right now. */
export type VideoDetails = Video & { processing: ProcessingStatus | null };

export type ProcessingStatus = {
  state: "not_started" | "running" | "done" | "failed" | "refused";
  newest_version: Version | null;
  jobs_done: number;
  jobs: number | null;
  problem: string | null;
};

/** Each quality is the number of pixels on the short side. */
export type Version = { number: number; qualities: number[]; has_sound: boolean };

/** `PlayerEvent` in the same file. Segments count from 0 through the whole video. */
export type PlayerEvent =
  | { kind: "play"; segment: number }
  | { kind: "stall"; segment: number; millis: number }
  | { kind: "seek"; from: number; to: number };

/** `ClusterStatus` in the same file. */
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

/** `ClusterEvent` in `crates/reel-types/src/events.rs`. */
export type ClusterEvent =
  | { node_added: { node: number } }
  | { node_down: { node: number } }
  | { node_back: { node: number } }
  | { disk_replaced: { node: number } }
  | { video_hot: { video: string } }
  | { video_cool: { video: string } };

export type Answer<T> = { ok: true; body: T } | { ok: false; reason: string };

export function listVideos() {
  return get<{ videos: Video[] }>("/v1/videos");
}

export function showVideo(id: string) {
  return get<VideoDetails>(`/v1/videos/${id}`);
}

export function startProcessing(id: string) {
  return ask(`/v1/videos/${id}/process`, { method: "POST" }, async () => undefined);
}

/** Nobody sends a lost report again, because the server may have counted it. */
export function sendReport(id: string, events: PlayerEvent[]) {
  const request = {
    method: "POST",
    headers: { "Content-Type": "application/json", [SESSION_HEADER]: SESSION },
    body: JSON.stringify({ events }),
    // Lets the last report leave a page that is being closed.
    keepalive: true,
  };
  return ask(`/v1/videos/${id}/events`, request, async () => undefined);
}

export function showCluster() {
  return get<ClusterStatus>("/v1/cluster", CLUSTER_TIME_LIMIT);
}

/** How many watch each hot video, by its ID. */
export function showViewers() {
  return get<{ viewers: Record<string, number> }>("/v1/cluster/viewers");
}

/** The oldest event comes first. */
export function showTimeline() {
  return get<{ events: { at: number; change: ClusterEvent }[] }>("/v1/cluster/events");
}

/** How often each segment was played, from the first one to the last. */
export function showReplays(id: string) {
  return get<{ plays: number[] }>(`/v1/videos/${id}/replays`);
}

export function masterUrl(id: string) {
  return `/v1/videos/${id}/master.m3u8`;
}

export function originalUrl(id: string) {
  return `/v1/videos/${id}/original`;
}

function get<T>(path: string, limit = TIME_LIMIT) {
  return ask<T>(path, {}, (response) => response.json(), limit);
}

async function ask<T>(
  path: string,
  request: RequestInit,
  read: (response: Response) => Promise<T>,
  limit = TIME_LIMIT,
): Promise<Answer<T>> {
  try {
    const response = await fetch(path, { ...request, signal: AbortSignal.timeout(limit) });
    if (response.ok) {
      return { ok: true, body: await read(response) };
    }
    const { error } = await response.json();
    return { ok: false, reason: `The server reported a problem: ${error}.` };
  } catch {
    // The server answers in JSON even when it fails, so this answer is not from it.
    return { ok: false, reason: "The server cannot be reached." };
  }
}
