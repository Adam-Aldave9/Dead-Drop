import { commitUpload, openUpload, type Refusal, type Video } from "../api";
import { keepOwned } from "../owned";
import { randomHex } from "../random";
import { isAllIn, removeRecord, saveRecord, type UploadRecord } from "./record";
import { type Sending, sendPart } from "./sendPart";

const MOST_AT_ONCE = 4;
/** Another part is sent at the same time if one takes less than this. */
const FAST = 15_000;
/** Only one is, once a part takes longer than this. */
const SLOW = 30_000;
/** The gateway gives a part 60 seconds to arrive. */
const LONGEST = 65_000;
/** A part that takes longer than this, and far longer than the last one, is stuck. */
const SHORTEST = 10_000;
const FAR_LONGER = 3;
/** The same as in `video put`. */
const PATIENCE = 120_000;
/** Two that get stuck on a slow connection would use up all of that time. */
const FEWEST_TRIES = 5;
const FIRST_PAUSE = 500;
const LONGEST_PAUSE = 5_000;
const TICK = 500;
/** The speed is the average of this time. */
const SPEED_TIME = 15_000;

export type Phase =
  | { name: "sending" }
  /** Everything is in, and waits for the user to save it. */
  | { name: "sent" }
  | { name: "saving" }
  /** Nothing happens until someone calls `resume`. */
  | { name: "paused"; reason: string }
  /** Nothing happens until someone calls `resume` with the file. */
  | { name: "needs_file"; reason?: string }
  | { name: "refused"; reason: string }
  | { name: "saved"; video: Video; isKeyKept: boolean };

export type Progress = {
  phase: Phase;
  bytes: number;
  /** In bytes for each second. `undefined` until it can be told. */
  speed?: number;
  /** Not even one part alone arrives in time. */
  isTooSlow: boolean;
  /** Why the last request failed, until the next one succeeds. */
  trouble?: string;
};

type PartInTransit = { sending: Sending; start: number; bytes: number };

/** Sends one file, and saves it as a video once somebody wants its link. */
export class Upload {
  private progress: Progress;
  private file: File | undefined;
  private wantsLink: boolean;
  private inTransit = new Map<number, PartInTransit>();
  private mostAtOnce = 1;
  /** How long the last full part took. */
  private lastTook: number | undefined;
  private lastProgress = performance.now();
  /** Tries in a row. Parts that fail together count as one. */
  private failures = 0;
  private isPausing = false;
  /** A part that is sent again is no progress, or a server that loses all could go on forever. */
  private hasSent = new Set<number>();
  private samples: { at: number; bytes: number }[] = [];
  private isStopped = false;
  private isWorking = false;
  private hasNews = false;
  private onNews = () => {};
  private listeners = new Set<() => void>();
  private timer: number | undefined;

  constructor(
    readonly record: UploadRecord,
    file?: File,
  ) {
    this.file = file;
    this.wantsLink = record.isCommitting;
    this.progress = { phase: { name: "sending" }, bytes: this.countBytes(), isTooSlow: false };
  }

  subscribe = (listener: () => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  snapshot = () => this.progress;

  start() {
    saveRecord(this.record);
    this.isStopped = false;
    this.timer ??= window.setInterval(() => this.tick(), TICK);
    window.addEventListener("online", this.onOnline);
    void this.work();
  }

  /** Whoever opens the page again can go on from here. */
  stop() {
    this.isStopped = true;
    this.abortAll();
    window.clearInterval(this.timer);
    this.timer = undefined;
    window.removeEventListener("online", this.onOnline);
    this.wake();
  }

  cancel() {
    this.stop();
    removeRecord(this.record);
  }

  rename(title: string) {
    this.record.title = title;
    saveRecord(this.record);
  }

  /** Saves the video as soon as all of it is in. */
  requestLink() {
    this.wantsLink = true;
    this.noteProgress();
    if (this.progress.phase.name === "sent") this.enter({ name: "saving" });
    this.wake();
  }

  hasRequestedLink() {
    return this.wantsLink;
  }

  resume(file = this.file) {
    this.file = file;
    this.noteProgress();
    this.isPausing = false;
    this.enter({ name: "sending" });
    void this.work();
  }

  private onOnline = () => {
    if (this.progress.phase.name === "paused") this.resume();
  };

  private async work() {
    if (this.isWorking) return;
    this.isWorking = true;
    while (!this.isStopped && isActive(this.progress.phase)) {
      const { upload } = this.record;
      if (this.isPausing) await this.somethingNew();
      else if (!upload) await this.open();
      else if (!isAllIn(this.record)) await this.sendMore(upload);
      else if (!this.wantsLink) await this.waitForWish();
      else await this.commit(upload);
    }
    this.isWorking = false;
  }

  private wake() {
    this.hasNews = true;
    this.onNews();
  }

  /** Returns at once if something has happened since the last call. */
  private async somethingNew() {
    if (!this.hasNews) {
      await new Promise<void>((resolve) => {
        this.onNews = resolve;
      });
    }
    this.hasNews = false;
  }

  private async waitForWish() {
    this.enter({ name: "sent" });
    await this.somethingNew();
  }

  private async open() {
    const answer = await openUpload(this.record.openRequest);
    if (this.isStopped) return;
    if (!answer.ok) {
      this.fail(answer);
      return;
    }
    const { record } = this;
    const { id, part_size: partSize } = answer.body;
    if (record.partSize !== partSize) {
      record.partSize = partSize;
      record.hashes = Array(Math.ceil(record.file.size / partSize)).fill(null);
    }
    record.upload = id;
    saveRecord(record);
  }

  private async sendMore(upload: string) {
    this.enter({ name: "sending" });
    const { partSize } = this.record;
    while (this.inTransit.size < this.mostAtOnce) {
      const part = this.record.hashes.findIndex(
        (hash, part) => hash === null && !this.inTransit.has(part),
      );
      if (part < 0) break;
      if (!this.file) {
        this.enter({ name: "needs_file" });
        return;
      }
      const from = part * partSize;
      let data: ArrayBuffer;
      try {
        // Read first, because a request that fails does not say that it was because of the file.
        data = await this.file.slice(from, from + partSize).arrayBuffer();
      } catch {
        this.abortAll();
        this.file = undefined;
        const reason = "The browser can no longer read this file. Has it changed, or moved?";
        this.enter({ name: "needs_file", reason });
        return;
      }
      if (this.isStopped || !isActive(this.progress.phase)) return;
      if (this.record.upload !== upload) return;
      void this.send(upload, part, data);
    }
    await this.somethingNew();
  }

  private async send(upload: string, part: number, data: ArrayBuffer) {
    const start = performance.now();
    const transit: PartInTransit = {
      start,
      bytes: 0,
      sending: sendPart(upload, part, data, (bytes) => {
        transit.bytes = Math.min(bytes, data.byteLength);
      }),
    };
    this.inTransit.set(part, transit);
    const answer = await transit.sending.answer;
    // Somebody has given up on it, and may have sent it again already.
    if (this.inTransit.get(part) !== transit) return;
    this.inTransit.delete(part);

    const took = performance.now() - start;
    if (answer.ok) {
      this.record.hashes[part] = answer.body.hash;
      saveRecord(this.record);
      if (!this.hasSent.has(part)) this.noteProgress();
      this.hasSent.add(part);
      if (data.byteLength === this.record.partSize) this.lastTook = took;
      if (took < FAST) this.mostAtOnce = Math.min(this.mostAtOnce + 1, MOST_AT_ONCE);
      if (took > SLOW) this.mostAtOnce = 1;
    } else {
      const isTooSlow = this.mostAtOnce === 1 && took > SLOW;
      this.mostAtOnce = 1;
      // Gives the next try more time, in case the connection has become slower.
      this.lastTook &&= Math.max(this.lastTook, took);
      if (isTooSlow) this.change({ isTooSlow });
      if (answer.status === 404) this.expire(answer);
      else this.fail(answer);
    }
    this.tick();
    this.wake();
  }

  private async commit(upload: string) {
    this.enter({ name: "saving" });
    const { record } = this;
    record.isCommitting = true;
    saveRecord(record);
    const answer = await commitUpload(upload, record.commitRequest, record.key, {
      title: record.title,
      name: record.file.name,
      media_type: record.mediaType,
      parts: record.hashes.filter((hash) => hash !== null),
    });
    if (this.isStopped) return;
    if (answer.ok) {
      const video = answer.body;
      const { key, title } = record;
      const isKeyKept = keepOwned({ id: video.id, key, title, addedAt: video.created_at });
      removeRecord(record);
      this.enter({ name: "saved", video, isKeyKept });
      this.stop();
    } else if (answer.missing) {
      const missing = new Set(answer.missing);
      const lost = (hash: string | null) => hash !== null && missing.has(hash);
      record.hashes = record.hashes.map((hash) => (lost(hash) ? null : hash));
      record.isCommitting = false;
      saveRecord(record);
      const reason = "The server asks for some parts of the file again.";
      if (this.hasSent.size > 0) this.fail({ ok: false, reason });
    } else if (answer.status === 404) {
      this.expire(answer);
    } else {
      this.fail(answer);
    }
  }

  /** The server keeps the parts for longer than the upload, so a new one can still use them. */
  private expire(refusal: Refusal) {
    const { record } = this;
    record.upload = undefined;
    record.openRequest = randomHex();
    record.commitRequest = randomHex();
    record.isCommitting = false;
    saveRecord(record);
    this.abortAll();
    this.fail({ ...refusal, status: undefined });
  }

  private fail({ status, reason }: Refusal) {
    if (status === 507) {
      this.pause("There is no room left for this video right now.");
      return;
    }
    if (status !== undefined && status < 500 && ![408, 409, 429].includes(status)) {
      this.abortAll();
      removeRecord(this.record);
      this.enter({ name: "refused", reason });
      this.stop();
      return;
    }
    this.change({ trouble: reason });
    if (this.isPausing) return;
    this.failures += 1;
    if (this.hasTriedEnough()) {
      this.pause(reason);
      return;
    }
    const pause = Math.min(FIRST_PAUSE * 2 ** (this.failures - 1), LONGEST_PAUSE);
    this.isPausing = true;
    window.setTimeout(() => {
      this.isPausing = false;
      this.wake();
    }, pause);
  }

  private hasTriedEnough() {
    // Not one full part has arrived yet, so more tries would not help either.
    const isHopeless = this.progress.isTooSlow && this.lastTook === undefined;
    const waited = performance.now() - this.lastProgress;
    return waited >= PATIENCE && (isHopeless || this.failures >= FEWEST_TRIES);
  }

  private pause(reason: string) {
    this.abortAll();
    this.enter({ name: "paused", reason });
  }

  private noteProgress() {
    this.lastProgress = performance.now();
    this.failures = 0;
    this.change({ trouble: undefined, isTooSlow: false });
  }

  private abortAll() {
    const sendings = [...this.inTransit.values()];
    this.inTransit.clear();
    for (const { sending } of sendings) sending.abort();
  }

  private tick() {
    const now = performance.now();
    for (const { start, sending } of this.inTransit.values()) {
      const took = now - start;
      const isStuck = took > SHORTEST && took > FAR_LONGER * (this.lastTook ?? Infinity);
      if (isStuck || took > LONGEST) sending.abort();
    }
    const bytes = this.countBytes();
    this.samples.push({ at: now, bytes });
    this.samples = this.samples.filter(({ at }) => now - at <= SPEED_TIME);
    this.change({ bytes, speed: this.speed() });
  }

  private speed() {
    const [first, last] = [this.samples[0], this.samples.at(-1)];
    if (!first || !last || last.at - first.at < 2 * TICK) return undefined;
    return Math.max(0, ((last.bytes - first.bytes) / (last.at - first.at)) * 1_000);
  }

  private countBytes() {
    const { partSize, hashes, file } = this.record;
    let bytes = 0;
    hashes.forEach((hash, part) => {
      if (hash !== null) bytes += Math.min(partSize, file.size - part * partSize);
    });
    for (const transit of this.inTransit.values()) bytes += transit.bytes;
    return bytes;
  }

  private enter(phase: Phase) {
    if (phase.name !== this.progress.phase.name) this.change({ phase, bytes: this.countBytes() });
  }

  private change(news: Partial<Progress>) {
    this.progress = { ...this.progress, ...news };
    for (const listener of this.listeners) listener();
  }
}

/** Whether something still goes on by itself. */
export function isActive({ name }: Phase) {
  return name === "sending" || name === "sent" || name === "saving";
}
