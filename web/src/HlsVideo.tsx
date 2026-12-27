import type Hls from "hls.js";
import type { LoadPolicy, RetryConfig } from "hls.js";
import { type RefObject, useEffect, useRef, useState } from "react";

import { masterUrl, SESSION, SESSION_HEADER } from "./api";
import { notePosition, type Position } from "./position";
import { Problem } from "./Problem";
import { reportPlayback } from "./reportPlayback";

/** Much more would hide a lost node, and viewers could not be counted by their requests. */
const BUFFER_SECONDS = 12;
/** Picture and sound share one count: 10 seconds if both fail, and up to 30 if only one does. */
const MOST_RETRIES = 20;
const MOST_RETRIES_OF_THE_FIRST_REQUEST = 10;

const SETTINGS = {
  // hls.js treats the first as a minimum, and may hold minutes without the second.
  maxBufferLength: BUFFER_SECONDS,
  maxMaxBufferLength: BUFFER_SECONDS,
  // hls.js weighs a segment by its download time. With its 3 and 9 seconds, the player reacts too late.
  abrEwmaFastVoD: 1,
  abrEwmaSlowVoD: 3,
  manifestLoadPolicy: retryUpTo(MOST_RETRIES_OF_THE_FIRST_REQUEST),
  playlistLoadPolicy: retryUpTo(MOST_RETRIES),
  fragLoadPolicy: retryUpTo(MOST_RETRIES),
  xhrSetup: (request: XMLHttpRequest, url: string) => {
    // hls.js would open the request only after this, which is too late for a header.
    request.open("GET", url);
    request.setRequestHeader(SESSION_HEADER, SESSION);
  },
};

type Props = {
  id: string;
  /** Another number loads the video again and carries on at the same position. */
  version: number;
  position: RefObject<Position>;
  onBuffer: (secondsAhead: number) => void;
};

export function HlsVideo({ id, version, position, onBuffer }: Props) {
  const [problem, setProblem] = useState<string>();
  const video = useRef<HTMLVideoElement>(null);
  const lastPlayed = useRef<number>(undefined);

  useEffect(() => {
    const player = video.current;
    if (!player || problem) return;

    let hls: Hls | undefined;
    let report: ReturnType<typeof reportPlayback> | undefined;
    let isGone = false;

    async function start(player: HTMLVideoElement) {
      const { default: HlsJs } = await import("hls.js");
      if (isGone) return;
      if (!HlsJs.isSupported()) {
        setProblem("This browser cannot play this video.");
        return;
      }
      const { at, wasPlaying } = position.current;
      hls = new HlsJs({ ...SETTINGS, startPosition: at });
      report = reportPlayback({ id, hls, player, startsAt: at, lastPlayed });
      hls.on(HlsJs.Events.FRAG_CHANGED, (_, { frag }) => report?.show(frag.sn));
      hls.on(HlsJs.Events.MANIFEST_PARSED, () => {
        // The browser may refuse. The person can then press play.
        if (wasPlaying) player.play().catch(() => undefined);
      });
      hls.on(HlsJs.Events.FRAG_BUFFERED, () => {
        // hls.js would avoid a size for the rest of the video once a single segment of it failed.
        for (const level of hls?.levels ?? []) level.fragmentError = 0;
      });
      hls.on(HlsJs.Events.ERROR, (_, { fatal, type }) => {
        if (!fatal) return;
        setProblem(
          type === HlsJs.ErrorTypes.NETWORK_ERROR
            ? "The server stopped sending this video."
            : "This browser cannot play this video.",
        );
      });
      hls.loadSource(masterUrl(id));
      hls.attachMedia(player);
    }
    start(player).catch(() => {
      if (!isGone) setProblem("The server cannot be reached.");
    });

    return () => {
      isGone = true;
      notePosition(position, player);
      report?.stop();
      hls?.destroy();
    };
  }, [id, version, position, problem]);

  function reportBuffer() {
    if (video.current) onBuffer(secondsAhead(video.current));
  }

  return (
    <>
      {problem && <Problem reason={problem} onRetry={() => setProblem(undefined)} />}
      <video
        ref={video}
        controls
        hidden={problem !== undefined}
        onProgress={reportBuffer}
        onTimeUpdate={reportBuffer}
        onSeeking={reportBuffer}
      />
    </>
  );
}

function secondsAhead({ buffered, currentTime }: HTMLVideoElement) {
  for (let i = 0; i < buffered.length; i += 1) {
    if (buffered.start(i) <= currentTime && currentTime < buffered.end(i)) {
      return buffered.end(i) - currentTime;
    }
  }
  return 0;
}

function retryUpTo(maxNumRetry: number): LoadPolicy {
  const retry = {
    maxNumRetry,
    maxRetryDelayMs: 1_000,
    // By default, hls.js gives up on the first playlist if a lost gateway breaks the connection.
    shouldRetry: (_: RetryConfig | null | undefined, retries: number) => retries < maxNumRetry,
  };
  return {
    default: {
      maxTimeToFirstByteMs: 3_000,
      maxLoadTimeMs: 8_000,
      timeoutRetry: { ...retry, retryDelayMs: 0 },
      errorRetry: { ...retry, retryDelayMs: 1_000 },
    },
  };
}
