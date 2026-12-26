import type { RefObject } from "react";

/** Where a video stopped, so that it can carry on there from another source. */
export type Position = { at: number; wasPlaying: boolean };

/** A player that has loaded nothing yet does not know where it is. */
export function notePosition(position: RefObject<Position>, player: HTMLVideoElement) {
  if (player.readyState > HTMLMediaElement.HAVE_NOTHING) {
    position.current = { at: player.currentTime, wasPlaying: !player.paused };
  }
}
