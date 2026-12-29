import type { RefObject } from "react";

/** Where a video stopped, so that it can carry on there from another source. */
export type Position = { at: number; wasPlaying: boolean };

/** Not before it has loaded something, and has gone to where it should start. */
export function isInPlace({ readyState, seeking, currentTime }: HTMLVideoElement) {
  if (readyState === HTMLMediaElement.HAVE_NOTHING) return false;
  return seeking || currentTime > 0 || readyState >= HTMLMediaElement.HAVE_CURRENT_DATA;
}

export function notePosition(position: RefObject<Position>, player: HTMLVideoElement) {
  if (isInPlace(player)) {
    position.current = { at: player.currentTime, wasPlaying: !player.paused };
  }
}
