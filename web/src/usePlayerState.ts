import { type RefObject, useCallback, useEffect, useState } from "react";

import { isInPlace, type Position } from "./position";

const EVENTS = [
  "canplay",
  "durationchange",
  "emptied",
  "ended",
  "loadeddata",
  "loadedmetadata",
  "pause",
  "play",
  "playing",
  "progress",
  "resize",
  "seeked",
  "seeking",
  "timeupdate",
  "volumechange",
  "waiting",
];

/** While another source loads, it still says what the last one was. All times are in seconds. */
export type PlayerState = {
  isReady: boolean;
  isPaused: boolean;
  isWaiting: boolean;
  time: number;
  length: number;
  /** Up to where the player can go on without the server. */
  loadedUntil: number;
  volume: number;
  isMuted: boolean;
  /** Width divided by height. */
  shape: number | undefined;
};

const NOTHING_YET: PlayerState = {
  isReady: false,
  isPaused: true,
  isWaiting: true,
  time: 0,
  length: 0,
  loadedUntil: 0,
  volume: 1,
  isMuted: false,
  shape: undefined,
};

export function usePlayerState(
  player: RefObject<HTMLVideoElement | null>,
  position: RefObject<Position>,
) {
  const [state, setState] = useState(NOTHING_YET);

  const refresh = useCallback(() => {
    const element = player.current;
    if (element) setState((last) => look(element, position.current, last));
  }, [player, position]);

  useEffect(() => {
    const element = player.current;
    const listening = new AbortController();
    for (const event of EVENTS) {
      element?.addEventListener(event, refresh, { signal: listening.signal });
    }
    return () => listening.abort();
  }, [player, refresh]);

  function toggle() {
    const element = player.current;
    if (!element) return;
    // A source that is still loading reads this once it is ready.
    position.current.wasPlaying = state.isPaused;
    if (state.isPaused) {
      element.play().catch(() => undefined);
    } else {
      element.pause();
    }
    refresh();
  }

  function seek(time: number) {
    const element = player.current;
    if (!element || !state.isReady) return;
    element.currentTime = Math.min(Math.max(time, 0), state.length);
    refresh();
  }

  function setVolume(volume: number) {
    const element = player.current;
    if (!element) return;
    element.volume = Math.min(Math.max(volume, 0), 1);
    element.muted = false;
    refresh();
  }

  function toggleSound() {
    const element = player.current;
    if (!element) return;
    if (element.volume === 0) element.volume = 1;
    element.muted = !state.isMuted;
    refresh();
  }

  return { state, toggle, seek, setVolume, toggleSound };
}

function look(
  player: HTMLVideoElement,
  { wasPlaying }: Position,
  last: PlayerState,
): PlayerState {
  const { buffered, currentTime: time, duration, ended, paused, readyState, volume } = player;
  const isMuted = player.muted || volume === 0;
  if (!isInPlace(player)) {
    return { ...last, isReady: false, isPaused: !wasPlaying, isWaiting: true, volume, isMuted };
  }
  const needed = paused ? HTMLMediaElement.HAVE_CURRENT_DATA : HTMLMediaElement.HAVE_FUTURE_DATA;
  let loadedUntil = time;
  for (let range = 0; range < buffered.length; range += 1) {
    if (buffered.start(range) <= time) loadedUntil = Math.max(time, buffered.end(range));
  }
  return {
    isReady: true,
    isPaused: paused,
    isWaiting: !ended && readyState < needed,
    time,
    length: Number.isFinite(duration) ? duration : last.length,
    loadedUntil,
    volume,
    isMuted,
    shape: player.videoWidth > 0 ? player.videoWidth / player.videoHeight : last.shape,
  };
}
