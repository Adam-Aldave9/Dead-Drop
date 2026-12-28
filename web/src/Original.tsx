import { type RefObject, useLayoutEffect, useRef, useState } from "react";

import { originalUrl, showVideo } from "./api";
import { notePosition, type Position } from "./position";
import type { Playback } from "./usePlayback";

/** Together about as long as the cluster needs to replace a node that died. */
const MOST_RETRIES = 10;
const RETRY_PAUSE = 1_000;
/** A gateway that is missing for a moment looks like an unknown format. */
const MOST_RETRIES_OF_A_FORMAT = 2;

/** `isFormat` says that the browser cannot play such a file at all. */
export type OriginalProblem = { reason: string; isFormat: boolean };

type Props = {
  id: string;
  position: RefObject<Position>;
  playback: Playback;
  /** Then nothing is played until it is solved. */
  hasProblem: boolean;
  onProblem: (problem: OriginalProblem) => void;
};

/** Plays the file as it was uploaded, if the browser can. */
export function Original({ id, position, playback, hasProblem, onProblem }: Props) {
  const { player, handlers } = playback;
  /** What the page says while it tries again. */
  const [notice, setNotice] = useState<string>();
  const [hasPicture, setHasPicture] = useState(true);
  const retries = useRef(0);
  const isSilent = useRef(false);
  const hadLoaded = useRef(false);

  // Before the element leaves the page, because that pauses it.
  useLayoutEffect(() => {
    const element = player.current;
    return () => {
      if (element) notePosition(position, element);
    };
  }, [player, position, hasProblem]);

  async function recover(element: HTMLVideoElement) {
    const { error, readyState, currentTime } = element;
    if (readyState > HTMLMediaElement.HAVE_NOTHING) {
      if (currentTime > position.current.at) {
        retries.current = 0;
      }
      notePosition(position, element);
      hadLoaded.current = true;
    }
    const answer = await showVideo(id);
    const isCut =
      !error ||
      error.code === MediaError.MEDIA_ERR_NETWORK ||
      (error.code === MediaError.MEDIA_ERR_SRC_NOT_SUPPORTED &&
        hadLoaded.current);

    let problem = { reason: "This browser cannot play the format of this video.", isFormat: true };
    let most = MOST_RETRIES_OF_A_FORMAT;
    if (!answer.ok) {
      problem = { reason: answer.reason, isFormat: false };
      most = answer.status === 404 ? 0 : MOST_RETRIES;
    } else if (isCut) {
      problem = { reason: "The server stopped sending this video.", isFormat: false };
      most = MOST_RETRIES;
    } else if (error?.code === MediaError.MEDIA_ERR_DECODE) {
      most = 0;
    }
    if (retries.current >= most) {
      retries.current = 0;
      setNotice(undefined);
      onProblem(problem);
      return;
    }
    retries.current += 1;
    setNotice(hadLoaded.current ? "The video stopped. Trying again…" : "Loading…");
    setTimeout(() => player.current?.load(), error ? RETRY_PAUSE : 0);
  }

  /** A gateway can vanish without closing its connections. The browser would wait for it forever. */
  function recoverFromSilence(player: HTMLVideoElement) {
    if (isSilent.current && player.readyState < HTMLMediaElement.HAVE_FUTURE_DATA) {
      isSilent.current = false;
      void recover(player);
    }
  }

  function resume(player: HTMLVideoElement) {
    setNotice(undefined);
    setHasPicture(player.videoWidth > 0);
    const { at, wasPlaying } = position.current;
    if (at > 0) {
      player.currentTime = at;
    }
    if (wasPlaying) {
      // The browser may refuse. The person can then press play.
      player.play().catch(() => undefined);
    }
  }

  return (
    <>
      {!hasProblem && (
        <video
          ref={player}
          src={originalUrl(id)}
          controls
          {...handlers}
          onLoadedMetadata={(event) => resume(event.currentTarget)}
          onError={(event) => void recover(event.currentTarget)}
          onProgress={() => {
            isSilent.current = false;
          }}
          onStalled={(event) => {
            isSilent.current = true;
            recoverFromSilence(event.currentTarget);
          }}
          onWaiting={(event) => {
            handlers.onWaiting();
            recoverFromSilence(event.currentTarget);
          }}
        />
      )}
      {notice && (
        <p className="message" role="status">
          {notice}
        </p>
      )}
      {!hasProblem && !hasPicture && (
        <p className="message">This browser can play only the sound of this video.</p>
      )}
    </>
  );
}
