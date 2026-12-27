import { type PointerEvent, useCallback, useState } from "react";

import { showReplays } from "./api";
import { formatNumber, formatPosition } from "./format";
import { usePolling } from "./usePolling";

const PERIOD = 10_000;
/** The worker cuts at the nearest whole frame. */
const SECONDS_PER_SEGMENT = 6;
/** More would be too narrow for gaps. */
const MOST_BARS_WITH_GAPS = 200;

/** One bar for each segment. It shows nothing as long as nobody has played the video. */
export function Replays({ id }: { id: string }) {
  const ask = useCallback(() => showReplays(id), [id]);
  const { last, problem } = usePolling(ask, PERIOD);
  const [pointedAt, setPointedAt] = useState<number>();

  const plays = (!problem && last?.plays) || [];
  const most = plays.reduce((most, count) => Math.max(most, count), 0);
  if (most === 0) {
    return null;
  }
  const peak = plays.indexOf(most);
  const slot = 100 / plays.length;
  const isCrowded = plays.length > MOST_BARS_WITH_GAPS;
  const width = isCrowded ? `${slot}%` : `max(${slot * 0.8}%, ${slot}% - 2px)`;

  function pointAt({ clientX, currentTarget }: PointerEvent<SVGSVGElement>) {
    const { left, width } = currentTarget.getBoundingClientRect();
    const segment = Math.floor(((clientX - left) / width) * plays.length);
    setPointedAt(Math.min(Math.max(segment, 0), plays.length - 1));
  }

  return (
    <figure className="replays">
      <svg
        role="img"
        aria-label={`How often each part was played. Most replayed ${describe(peak)}`}
        // Without this, there are light lines between bars that touch.
        shapeRendering={isCrowded ? "crispEdges" : undefined}
        onPointerDown={pointAt}
        onPointerMove={pointAt}
        onPointerLeave={() => setPointedAt(undefined)}
      >
        {plays.map((count, segment) => (
          <rect
            key={segment}
            className={segment === pointedAt ? "pointed" : undefined}
            x={`${segment * slot}%`}
            y={`${100 - (count / most) * 100}%`}
            style={{ width }}
            // The lower end is cut off, so that only the upper one is round.
            height={count > 0 ? "110%" : 0}
            rx={2}
          />
        ))}
      </svg>
      <figcaption>
        {pointedAt === undefined ? `Most replayed ${describe(peak)}` : `Played ${describe(pointedAt)}`}
      </figcaption>
    </figure>
  );

  function describe(segment: number) {
    const count = plays[segment] ?? 0;
    const times = count === 1 ? "once" : `${formatNumber(count)} times`;
    return `at ${formatPosition(segment * SECONDS_PER_SEGMENT)}, ${times}`;
  }
}
