import type Hls from "hls.js";
import type { FragLoadedData, LoadPolicy, RetryConfig } from "hls.js";
import { type RefObject, useEffect, useRef, useState } from "react";

import { masterUrl, NODE_HEADER, SESSION, SESSION_HEADER } from "./api";
import { notePosition, type Position } from "./position";
import { Problem } from "./Problem";
import { reportPlayback } from "./reportPlayback";
import type { Playback, Segment } from "./usePlayback";

/** Much more would hide a lost node. */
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
  playback: Playback;
  /** Called whenever the server does not send something, even if the player tries again. */
  onTrouble: () => void;
};

export function HlsVideo({ id, version, position, playback, onTrouble }: Props) {
  const { player: video, handlers, setSegment } = playback;
  const [problem, setProblem] = useState<string>();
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
      hls.on(HlsJs.Events.FRAG_LOADED, (_, loaded) => {
        const segment = hls && describeSegment(hls, loaded);
        if (segment) setSegment(segment);
      });
      hls.on(HlsJs.Events.MANIFEST_PARSED, () => {
        // The browser may refuse. The person can then press play.
        if (wasPlaying) player.play().catch(() => undefined);
      });
      hls.on(HlsJs.Events.FRAG_BUFFERED, () => {
        // hls.js would avoid a size for the rest of the video once a single segment of it failed.
        for (const level of hls?.levels ?? []) level.fragmentError = 0;
      });
      hls.on(HlsJs.Events.ERROR, (_, { fatal, type }) => {
        if (type === HlsJs.ErrorTypes.NETWORK_ERROR) onTrouble();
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
      if (isGone) return;
      setProblem("The server cannot be reached.");
      onTrouble();
    });

    return () => {
      isGone = true;
      notePosition(position, player);
      report?.stop();
      hls?.destroy();
    };
  }, [id, version, position, video, setSegment, onTrouble, problem]);

  return (
    <>
      {problem && <Problem reason={problem} onRetry={() => setProblem(undefined)} />}
      <video ref={video} controls hidden={problem !== undefined} {...handlers} />
    </>
  );
}

/** `undefined` for the sound, which often comes from another node. */
function describeSegment(hls: Hls, { frag, networkDetails }: FragLoadedData): Segment | undefined {
  const level = hls.levels[frag.level];
  if (frag.type !== "main" || !level) return undefined;
  const [request] = performance.getEntriesByName(frag.url).slice(-1);
  // The browser keeps only a few hundred of them, and then adds no more.
  performance.clearResourceTimings();
  const isCached = request instanceof PerformanceResourceTiming && request.transferSize === 0;
  const node = (networkDetails as XMLHttpRequest).getResponseHeader(NODE_HEADER) ?? undefined;
  return { node: isCached ? undefined : node, quality: Math.min(level.width, level.height) };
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
