import { type CSSProperties, useRef, useState } from "react";

import { formatPosition } from "./format";
import type { PlayerState } from "./usePlayerState";

type Props = { state: PlayerState; onSeek: (time: number) => void };

/** Seeks only once the slider is let go, so that the server is asked for one place. */
export function SeekBar({ state: { isReady, time, length, loadedUntil }, onSeek }: Props) {
  const [target, setTarget] = useState<number>();
  const drag = useRef<{ target?: number }>(undefined);
  const shown = target ?? time;

  function start() {
    const listening = new AbortController();
    const { signal } = listening;
    drag.current = {};
    const end = (event: Event) => {
      listening.abort();
      const chosen = drag.current?.target;
      drag.current = undefined;
      if (event.type === "pointerup" && chosen !== undefined) onSeek(chosen);
      setTarget(undefined);
    };
    window.addEventListener("pointerup", end, { signal });
    window.addEventListener("pointercancel", end, { signal });
  }

  function move(time: number) {
    if (drag.current) {
      drag.current.target = time;
      setTarget(time);
    } else {
      onSeek(time);
    }
  }

  const shares = {
    "--played": share(shown, length),
    "--loaded": share(Math.max(shown, loadedUntil), length),
  } as CSSProperties;
  return (
    <div className="seek" style={shares}>
      {target !== undefined && <output>{formatPosition(Math.floor(target))}</output>}
      <input
        type="range"
        aria-label="Position"
        aria-valuetext={`${formatPosition(Math.floor(shown))} of ${formatPosition(Math.floor(length))}`}
        min={0}
        max={length}
        step="any"
        value={shown}
        disabled={!isReady}
        onPointerDown={start}
        onChange={(event) => move(event.currentTarget.valueAsNumber)}
      />
    </div>
  );
}

function share(time: number, length: number) {
  return `${length > 0 ? (time / length) * 100 : 0}%`;
}
