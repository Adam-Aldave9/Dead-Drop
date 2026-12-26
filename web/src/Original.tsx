import { type RefObject, useLayoutEffect, useRef, useState } from "react";

import { originalUrl, showVideo } from "./api";
import { notePosition, type Position } from "./position";
import { Problem } from "./Problem";

/** Together about as long as the cluster needs to replace a node that died. */
const MOST_RETRIES = 10;
const RETRY_PAUSE = 1_000;
/** A gateway that is missing for a moment looks like an unknown format. */
const MOST_RETRIES_OF_A_FORMAT = 2;

type Props = {
  id: string;
  position: RefObject<Position>;
  problem: string | undefined;
  onProblem: (reason: string | undefined) => void;
};

/** Plays the file as it was uploaded, if the browser can. */
export function Original({ id, position, problem, onProblem }: Props) {
  const [isRetrying, setIsRetrying] = useState(false);
  const [hasPicture, setHasPicture] = useState(true);
  const player = useRef<HTMLVideoElement>(null);
  const retries = useRef(0);
  const isSilent = useRef(false);
  const hadLoaded = useRef(false);

  // Before the element leaves the page, because that pauses it.
  useLayoutEffect(() => {
    const element = player.current;
    return () => {
      if (element) notePosition(position, element);
    };
  }, [position, problem]);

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

    let reason = "This browser cannot play the format of this video.";
    let most = MOST_RETRIES_OF_A_FORMAT;
    if (!answer.ok) {
      reason = answer.reason;
      most = MOST_RETRIES;
    } else if (isCut) {
      reason = "The server stopped sending this video.";
      most = MOST_RETRIES;
    } else if (error?.code === MediaError.MEDIA_ERR_DECODE) {
      most = 0;
    }
    if (retries.current >= most) {
      retries.current = 0;
      setIsRetrying(false);
      onProblem(reason);
      return;
    }
    retries.current += 1;
    setIsRetrying(true);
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
    setIsRetrying(false);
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
      {problem ? (
        <Problem reason={problem} onRetry={() => onProblem(undefined)} />
      ) : (
        <video
          ref={player}
          src={originalUrl(id)}
          controls
          onLoadedMetadata={(event) => resume(event.currentTarget)}
          onError={(event) => void recover(event.currentTarget)}
          onProgress={() => {
            isSilent.current = false;
          }}
          onStalled={(event) => {
            isSilent.current = true;
            recoverFromSilence(event.currentTarget);
          }}
          onWaiting={(event) => recoverFromSilence(event.currentTarget)}
        />
      )}
      {isRetrying && (
        <p className="message" role="status">
          The video stopped. Trying again…
        </p>
      )}
      {!hasPicture && (
        <p className="message">This browser can play only the sound of this video.</p>
      )}
    </>
  );
}
