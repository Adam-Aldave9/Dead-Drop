import type Hls from "hls.js";
import type { RefObject } from "react";

import { type PlayerEvent, sendReport } from "./api";

const PERIOD = 10_000;
/** The server refuses a report with more. */
const MOST_EVENTS = 100;
/** In seconds. Shorter ones come from hls.js, which skips small gaps. */
const SHORTEST_SEEK = 1;

type Playback = {
  id: string;
  hls: Hls;
  player: HTMLVideoElement;
  startsAt: number;
  /** Outlives this player, so that a segment does not count again when another one carries on. */
  lastPlayed: RefObject<number | undefined>;
};

/** Tells the server every 10 seconds what the viewer has played, until it is stopped. */
export function reportPlayback({ id, hls, player, startsAt, lastPlayed }: Playback) {
  const events: PlayerEvent[] = [];
  let shown: number | undefined;
  let position = startsAt;
  let seekFrom: number | undefined;
  let stalledSince: number | undefined;

  /** A paused player shows segments without playing them. */
  function notePlay() {
    if (shown === undefined || shown === lastPlayed.current || player.paused) return;
    lastPlayed.current = shown;
    events.push({ kind: "play", segment: shown });
  }

  /** Dragging the slider pauses the player and makes many small seeks, which count as one. */
  function noteSeek() {
    if (seekFrom === undefined || player.paused) return;
    const [from, to] = [segmentAt(seekFrom), segmentAt(player.currentTime)];
    const isLong = Math.abs(player.currentTime - seekFrom) >= SHORTEST_SEEK;
    if (isLong && from !== undefined && to !== undefined) {
      events.push({ kind: "seek", from, to });
    }
    seekFrom = undefined;
  }

  function noteStall() {
    if (shown === undefined || stalledSince === undefined) return;
    const millis = Math.round(performance.now() - stalledSince);
    events.push({ kind: "stall", segment: shown, millis });
    stalledSince = undefined;
  }

  function segmentAt(time: number) {
    const loaded = hls.levels.find(({ details }) => details)?.details;
    return loaded?.fragments.filter(({ start }) => start <= time).at(-1)?.sn;
  }

  function send() {
    if (events.length > 0) void sendReport(id, events.splice(0, MOST_EVENTS));
  }

  const timer = window.setInterval(send, PERIOD);
  const listening = new AbortController();
  const { signal } = listening;
  window.addEventListener("pagehide", send, { signal });
  player.addEventListener(
    "timeupdate",
    () => {
      if (seekFrom === undefined && !player.seeking) position = player.currentTime;
    },
    { signal },
  );
  player.addEventListener(
    "seeking",
    () => {
      noteStall();
      seekFrom ??= position;
    },
    { signal },
  );
  player.addEventListener("seeked", noteSeek, { signal });
  player.addEventListener(
    "waiting",
    () => {
      // Waiting for the first segment, or for the one after a seek, is not a stall.
      if (shown !== undefined && !player.seeking) stalledSince ??= performance.now();
    },
    { signal },
  );
  player.addEventListener("pause", noteStall, { signal });
  player.addEventListener(
    "playing",
    () => {
      noteStall();
      noteSeek();
      notePlay();
    },
    { signal },
  );

  return {
    show(segment: number) {
      shown = segment;
      notePlay();
    },
    stop() {
      listening.abort();
      window.clearInterval(timer);
      noteStall();
      send();
    },
  };
}
