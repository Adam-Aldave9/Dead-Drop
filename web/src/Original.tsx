import { type RefObject, useEffect, useEffectEvent, useState } from "react";

import { originalUrl, showVideo } from "./api";
import { notePosition, type Position } from "./position";
import type { PlaybackProblem } from "./Problem";
import type { Playback } from "./usePlayback";

/** Together about as long as the cluster needs to replace a node that died. */
const MOST_RETRIES = 10;
const RETRY_PAUSE = 1_000;
/** A gateway that is missing for a moment looks like an unknown format. */
const MOST_RETRIES_OF_A_FORMAT = 2;

type Props = {
  id: string;
  position: RefObject<Position>;
  playback: Playback;
  /** Then nothing is played until it is solved. */
  hasProblem: boolean;
  onProblem: (problem: PlaybackProblem) => void;
  /** Called when the browser can play only the sound. */
  onNoPicture: () => void;
};

/** Plays the file as it was uploaded, if the browser can. */
export function Original(props: Props) {
  const { id, position, playback, hasProblem } = props;
  const { player, hasPlayedOriginal } = playback;
  /** What the page says while it tries again. */
  const [notice, setNotice] = useState<string>();
  const [hasPicture, setHasPicture] = useState(true);
  const giveUp = useEffectEvent(props.onProblem);
  const reportNoPicture = useEffectEvent(props.onNoPicture);

  useEffect(() => {
    const element = player.current;
    if (!element || hasProblem) return;

    const stopping = new AbortController();
    const { signal } = stopping;
    let retries = 0;
    let isSilent = false;
    let timer: number | undefined;

    async function recover(element: HTMLVideoElement) {
      const { error, readyState, currentTime } = element;
      if (readyState > HTMLMediaElement.HAVE_NOTHING) {
        if (currentTime > position.current.at) {
          retries = 0;
        }
        notePosition(position, element);
        hasPlayedOriginal.current = true;
      }
      const answer = await showVideo(id);
      if (signal.aborted) return;
      const isCut =
        !error ||
        error.code === MediaError.MEDIA_ERR_NETWORK ||
        (error.code === MediaError.MEDIA_ERR_SRC_NOT_SUPPORTED && hasPlayedOriginal.current);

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
      if (retries >= most) {
        setNotice(undefined);
        giveUp(problem);
        return;
      }
      retries += 1;
      setNotice(hasPlayedOriginal.current ? "The video stopped. Trying again…" : "Loading…");
      timer = window.setTimeout(() => element.load(), error ? RETRY_PAUSE : 0);
    }

    /** A gateway can vanish without closing its connections. The browser would wait for it forever. */
    function recoverFromSilence(element: HTMLVideoElement) {
      if (isSilent && element.readyState < HTMLMediaElement.HAVE_FUTURE_DATA) {
        isSilent = false;
        void recover(element);
      }
    }

    function resume(element: HTMLVideoElement) {
      hasPlayedOriginal.current = true;
      setNotice(undefined);
      const hasPicture = element.videoWidth > 0;
      setHasPicture(hasPicture);
      if (!hasPicture) reportNoPicture();
      const { at, wasPlaying } = position.current;
      if (at > 0) {
        element.currentTime = at;
      }
      if (wasPlaying) {
        // The browser may refuse. The person can then press play.
        element.play().catch(() => undefined);
      }
    }

    const listen = (event: string, react: () => void) =>
      element.addEventListener(event, react, { signal });
    listen("loadedmetadata", () => resume(element));
    listen("error", () => void recover(element));
    listen("progress", () => {
      isSilent = false;
    });
    listen("stalled", () => {
      isSilent = true;
      recoverFromSilence(element);
    });
    listen("waiting", () => recoverFromSilence(element));
    element.src = originalUrl(id);

    return () => {
      stopping.abort();
      window.clearTimeout(timer);
      notePosition(position, element);
      element.removeAttribute("src");
      element.load();
    };
  }, [id, player, position, hasPlayedOriginal, hasProblem]);

  if (hasProblem) return null;
  const note =
    notice ?? (hasPicture ? undefined : "This browser can play only the sound of this video.");
  return (
    note && (
      <p className="note" role="status">
        {note}
      </p>
    )
  );
}
