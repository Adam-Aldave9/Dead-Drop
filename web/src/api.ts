const TIME_LIMIT = 10_000;
/** A node answers in one second, even if it finds no leader. */
const CLUSTER_TIME_LIMIT = 2_000;

/** `VideoInfo` in `crates/reel-types/src/api.rs`. */
export type Video = {
  id: string;
  title: string;
  media_type: string;
  size: number;
  created_at: number;
};

/** `ClusterStatus` in the same file. */
export type ClusterStatus = {
  epoch: number;
  leader: number | null;
  nodes: NodeStatus[];
  missing: Missing;
};

/** `lost` is the part of the copies that no other node can supply. */
export type Missing = { copies: number; lost: number };

export type NodeStatus = {
  id: number;
  address: string;
  health: "responding" | "not_responding" | "down" | "unknown";
  last_check_in: {
    millis_ago: number;
    chunks: number;
    bytes: number;
    recent_reads: number;
    clock_ahead_millis: number;
    missing: Missing | null;
  } | null;
};

export type Answer<T> = { ok: true; body: T } | { ok: false; reason: string };

export function listVideos() {
  return get<{ videos: Video[] }>("/v1/videos");
}

export function showVideo(id: string) {
  return get<Video>(`/v1/videos/${id}`);
}

export function showCluster() {
  return get<ClusterStatus>("/v1/cluster", CLUSTER_TIME_LIMIT);
}

export function originalUrl(id: string) {
  return `/v1/videos/${id}/original`;
}

async function get<T>(path: string, limit = TIME_LIMIT): Promise<Answer<T>> {
  try {
    const signal = AbortSignal.timeout(limit);
    const response = await fetch(path, { signal });
    const body = await response.json();
    return response.ok
      ? { ok: true, body }
      : { ok: false, reason: `The server reported a problem: ${body.error}.` };
  } catch {
    // The server answers in JSON even when it fails, so this answer is not from it.
    return { ok: false, reason: "The server cannot be reached." };
  }
}
