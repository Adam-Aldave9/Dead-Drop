import type Hls from "hls.js";
import type { FragLoadedData, Level, LoadPolicy, RetryConfig } from "hls.js";
import { type RefObject, useEffect, useEffectEvent, useRef } from "react";

import { masterUrl, NODE_HEADER, SESSION, SESSION_HEADER } from "./api";
import { notePosition, type Position } from "./position";
import type { PlaybackProblem } from "./Problem";
import { reportPlayback } from "./reportPlayback";
import type { Playback, Segment } from "./usePlayback";

/** Much more would hide a lost node. */
const BUFFER_SECONDS = 12;
/** Picture and sound share one count: 10 seconds if both fail, and up to 30 if only one does. */
const MOST_RETRIES = 20;
const MOST_RETRIES_OF_THE_FIRST_REQUEST = 10;
/** So many segments in a row may be cut off halfway before a chosen quality is given up. */
const MOST_CUT_OFF = 2;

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
  /** Another one changes the size while the video goes on. */
  quality: number | "auto";
  position: RefObject<Position>;
  playback: Playback;
  /** Then nothing is played until it is solved. */
  hasProblem: boolean;
  onProblem: (problem: PlaybackProblem) => void;
  /** Called when the chosen quality is too much for the connection. */
  onQualityFailed: () => void;
  /** Called whenever the server does not send something, even if the player tries again. */
  onTrouble: () => void;
};

/** Plays the stream. It shows nothing itself. */
export function HlsVideo(props: Props) {
  const { id, version, quality, position, playback, hasProblem, onTrouble } = props;
  const { player: video, setSegment, setShownQuality, lastPlayed } = playback;
  const stream = useRef<Hls>(undefined);
  const giveUp = useEffectEvent((reason: string) => props.onProblem({ reason, isFormat: false }));
  const giveUpQuality = useEffectEvent(props.onQualityFailed);
  const getQuality = useEffectEvent(() => quality);

  useEffect(() => {
    const player = video.current;
    if (!player || hasProblem) return;

    let hls: Hls | undefined;
    let report: ReturnType<typeof reportPlayback> | undefined;
    let isGone = false;
    let cutOff = 0;

    async function start(player: HTMLVideoElement) {
      const { default: HlsJs } = await import("hls.js");
      if (isGone) return;
      if (!HlsJs.isSupported()) {
        giveUp("This browser cannot play this video.");
        return;
      }
      const { at } = position.current;
      hls = new HlsJs({ ...SETTINGS, startPosition: at });
      stream.current = hls;
      report = reportPlayback({ id, hls, player, startsAt: at, lastPlayed });
      hls.on(HlsJs.Events.FRAG_CHANGED, (_, { frag }) => report?.show(frag.sn));
      hls.on(HlsJs.Events.FRAG_LOADED, (_, loaded) => {
        const segment = hls && describeSegment(hls, loaded);
        if (!segment) return;
        cutOff = 0;
        setSegment(segment);
      });
      hls.on(HlsJs.Events.LEVEL_SWITCHED, (_, { level }) => {
        const shown = hls?.levels[level];
        if (!shown) return;
        setShownQuality(qualityOf(shown));
        // A paused browser keeps the old picture until it has to look for one.
        const isOld = qualityOf(shown) !== Math.min(player.videoWidth, player.videoHeight);
        if (player.paused && isOld) player.currentTime = player.currentTime;
      });
      hls.on(HlsJs.Events.MANIFEST_PARSED, (_, { levels }) => {
        const chosen = findLevel(levels, getQuality());
        if (hls && chosen >= 0) hls.loadLevel = chosen;
        // The browser may refuse. The person can then press play.
        if (position.current.wasPlaying) player.play().catch(() => undefined);
      });
      hls.on(HlsJs.Events.FRAG_BUFFERED, () => {
        // hls.js would avoid a size for the rest of the video once a single segment of it failed.
        for (const level of hls?.levels ?? []) level.fragmentError = 0;
      });
      hls.on(HlsJs.Events.ERROR, (_, { details, fatal, frag, type }) => {
        if (type === HlsJs.ErrorTypes.NETWORK_ERROR) onTrouble();
        if (!fatal) {
          if (!hls || getQuality() === "auto") return;
          const hadBegun = frag?.type === "main" && frag.stats.loading.first > 0;
          if (hadBegun && details === HlsJs.ErrorDetails.FRAG_LOAD_TIMEOUT) cutOff += 1;
          // After its last retry, hls.js itself goes back to choosing the size.
          if (cutOff >= MOST_CUT_OFF || hls.autoLevelEnabled) {
            cutOff = 0;
            // At once, because the next try follows right away.
            hls.loadLevel = -1;
            giveUpQuality();
          }
          return;
        }
        giveUp(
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
      giveUp("The server cannot be reached.");
      onTrouble();
    });

    return () => {
      isGone = true;
      notePosition(position, player);
      report?.stop();
      hls?.destroy();
      stream.current = undefined;
    };
  }, [id, version, position, video, setSegment, setShownQuality, lastPlayed, onTrouble, hasProblem]);

  useEffect(() => {
    if (stream.current && video.current) switchTo(stream.current, quality, video.current);
  }, [quality, video]);

  useEffect(
    () => () => {
      setSegment(undefined);
      setShownQuality(undefined);
    },
    [setSegment, setShownQuality],
  );

  return null;
}

function switchTo(hls: Hls, quality: number | "auto", { paused }: HTMLVideoElement) {
  const level = findLevel(hls.levels, quality);
  if (quality === "auto") {
    hls.loadLevel = -1;
  } else if (level >= 0) {
    const isShown = hls.currentLevel === level && hls.loadLevel === level;
    if (isShown) {
      // Keeps what is loaded, and only stops hls.js from changing the size.
      hls.loadLevel = level;
    } else if (paused) {
      hls.currentLevel = level;
    } else {
      hls.nextLevel = level;
    }
  }
}

/** -1 if there is none, such as for `auto` or before the playlist has arrived. */
function findLevel(levels: Level[], quality: number | "auto") {
  return levels.findIndex((level) => qualityOf(level) === quality);
}

function qualityOf({ width, height }: Level) {
  return Math.min(width, height);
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
  return { node: isCached ? undefined : node, quality: qualityOf(level) };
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
