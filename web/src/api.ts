import { randomHex } from "./random";

const TIME_LIMIT = 10_000;
/** Longer than the metadata nodes need to elect a new leader. */
const MOST_TRIES = 15;
const RETRY_PAUSE = 1_000;

/** The server may ask several nodes about every part of a large file. */
const COMMIT_TIME_LIMIT = 60_000;

const OWNER_HEADER = "Video-Owner-Key";
export const NODE_HEADER = "Video-Node";
export const SESSION_HEADER = "Video-Session";
/** Stands for one viewer, and is stored nowhere. The server counts no request without it. */
export const SESSION = randomHex();

/** `VideoInfo` in `crates/video-types/src/api.rs`. */
export type Video = {
  id: string;
  title: string;
  /** The file's own name. */
  name: string;
  /** What the uploader's browser said. `kind` is what the file is. */
  media_type: string;
  kind: FileKind;
  size: number;
  created_at: number;
};

/** By its first bytes, with the format. `FileKind` in `crates/video-types/src/kind.rs`. */
export type FileKind =
  | { video: "mp4" | "quicktime" | "matroska" | "webm" }
  | { audio: "mp3" | "m4a" | "flac" | "ogg" | "wav" }
  | { image: "png" | "jpeg" | "gif" | "webp" | "avif" }
  | "other";

/** `VideoDetails` in the same file. */
export type VideoDetails = Video & {
  /** `null` if the gateway cannot find out right now. */
  processing: ProcessingStatus | null;
  /** Whether the key is that of the uploader. Missing if the request had none. */
  yours?: boolean;
};

export type ProcessingStatus = {
  state: "not_started" | "running" | "done" | "failed" | "refused";
  newest_version: Version | null;
  /** Every size that the video gets, ready or not. */
  planned_qualities: number[];
  jobs_done: number;
  jobs: number | null;
  problem: string | null;
};

/** Each quality is the number of pixels on the short side. */
export type Version = { number: number; qualities: number[]; has_sound: boolean };

/** `PlayerEvent` in the same file. Segments count from 0 through the whole video. */
export type PlayerEvent =
  | { kind: "start" }
  | { kind: "play"; segment: number }
  | { kind: "stall"; segment: number; millis: number }
  | { kind: "seek"; from: number; to: number };

/** `VideoAnalytics` in the same file. */
export type VideoAnalytics = {
  /** `null` while nobody can tell how many watch right now. */
  viewers: number | null;
  views: number;
  stalls: number;
  stalled_millis: number;
  /** How often somebody began to save the file. */
  downloads: number;
  watched_seconds: number;
  /** How often each segment was played, from the first one to the last. */
  plays: number[];
};

/** `status` is missing if no server answered. */
export type Answer<T> = { ok: true; body: T } | Refusal;

/** `missing` has the hashes of the parts that the server lacks, if that is what stops a commit. */
export type Refusal = { ok: false; reason: string; status?: number; missing?: string[] };

/** The key is that of the uploader. The admin port asks for none. */
export function showVideo(id: string, key?: string) {
  const request = { headers: withKey(key) };
  return ask<VideoDetails>(`/v1/videos/${id}`, request, (response) => response.json());
}

export function startProcessing(id: string, key?: string) {
  return change(`/v1/videos/${id}/process`, "POST", key);
}

/** A video that is gone already counts as deleted, because the answer to an earlier try can be lost. */
export async function deleteVideo(id: string, key?: string): Promise<Answer<undefined>> {
  const answer = await change(`/v1/videos/${id}`, "DELETE", key);
  return !answer.ok && answer.status === 404 ? { ok: true, body: undefined } : answer;
}

/** The size of the largest file, in bytes. */
export function showLimits() {
  return get<{ largest_file: number }>("/v1/limits");
}

/** The same request ID always gets the same upload. */
export function openUpload(requestId: string) {
  const request = { method: "POST", headers: { "Idempotency-Key": requestId } };
  return ask<{ id: string; part_size: number }>("/v1/uploads", request, (response) =>
    response.json(),
  );
}

export type Commit = { title: string; name: string; media_type: string; parts: string[] };

/** The same request ID always gets the same video. */
export function commitUpload(id: string, requestId: string, key: string, commit: Commit) {
  const request = {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "Idempotency-Key": requestId,
      ...withKey(key),
    },
    body: JSON.stringify(commit),
  };
  const path = `/v1/uploads/${id}/commit`;
  return ask<Video>(path, request, (response) => response.json(), COMMIT_TIME_LIMIT);
}

function withKey(key: string | undefined): Record<string, string> {
  return key === undefined ? {} : { [OWNER_HEADER]: key };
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

export function showAnalytics(id: string) {
  return get<VideoAnalytics>(`/v1/videos/${id}/analytics`);
}

export function masterUrl(id: string) {
  return `/v1/videos/${id}/master.m3u8`;
}

export function originalUrl(id: string) {
  return `/v1/videos/${id}/original`;
}

/** The same bytes, but as a file with a name. */
export function downloadUrl(id: string) {
  return `/v1/videos/${id}/download`;
}

export function get<T>(path: string, limit = TIME_LIMIT) {
  return ask<T>(path, {}, (response) => response.json(), limit);
}

/** Tries again while there is no leader. The key tells the server that it is the same change. */
async function change(path: string, method: string, key?: string) {
  const headers = { "Idempotency-Key": randomHex(), ...withKey(key) };
  for (let tries = 1; ; tries += 1) {
    const answer = await ask(path, { method, headers }, async () => undefined);
    if (answer.ok || !mayPass(answer.status) || tries === MOST_TRIES) return answer;
    await new Promise((resolve) => setTimeout(resolve, RETRY_PAUSE));
  }
}

function mayPass(status: number | undefined) {
  return status === undefined || status >= 500;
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
    const { status } = response;
    const { error, missing } = await response.json();
    return { ok: false, reason: `The server reported a problem: ${error}.`, status, missing };
  } catch {
    // The server answers in JSON even when it fails, so this answer is not from it.
    return { ok: false, reason: "The server cannot be reached." };
  }
}
