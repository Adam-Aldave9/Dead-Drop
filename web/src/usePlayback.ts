import { useMemo, useRef, useState } from "react";

import { sendReport } from "./api";

/** Whoever comes back after this long watches the video once more. */
const LONGEST_BREAK = 30 * 60_000;

export type Segment = {
  /** Its number, or `undefined` if the browser had the segment in its own cache. */
  node: string | undefined;
  quality: number;
};

export type Playback = ReturnType<typeof usePlayback>;

/** What this browser knows about its own playback. It stays the same when the source changes. */
export function usePlayback(id: string) {
  const player = useRef<HTMLVideoElement>(null);
  const [stalls, setStalls] = useState(0);
  const [segment, setSegment] = useState<Segment>();
  /** That of the stream on the screen, which can be older than the last segment. */
  const [shownQuality, setShownQuality] = useState<number>();
  /** The last segment that was reported, so that it does not count again after a change of source. */
  const lastPlayed = useRef<number>(undefined);
  /** Then the browser knows the format, whatever else goes wrong. */
  const hasPlayedOriginal = useRef(false);

  const handlers = useMemo(() => {
    let lastWatched: number | undefined;
    let isRunning = false;
    const stop = () => {
      isRunning = false;
    };
    return {
      onPlaying() {
        const isView = lastWatched === undefined || Date.now() - lastWatched >= LONGEST_BREAK;
        if (isView) void sendReport(id, [{ kind: "start" }]);
        lastWatched = Date.now();
        isRunning = true;
      },
      onTimeUpdate() {
        if (isRunning) lastWatched = Date.now();
      },
      onWaiting() {
        // Waiting for the first segment, or for the one after a seek, is not a stall.
        if (isRunning) setStalls((stalls) => stalls + 1);
        isRunning = false;
      },
      // Another source begins with this one.
      onPlay: stop,
      onSeeking: stop,
      onPause: stop,
      onEmptied: stop,
    };
  }, [id]);

  return {
    player,
    handlers,
    stalls,
    segment,
    setSegment,
    shownQuality,
    setShownQuality,
    lastPlayed,
    hasPlayedOriginal,
  };
}
