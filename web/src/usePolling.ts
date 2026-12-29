import { useCallback, useEffect, useRef, useState } from "react";

import type { Answer } from "./api";

/** A node can be a moment behind, and give an old answer right after a change. */
const AWAKE_AT_LEAST = 10_000;

export type Polled<T> = {
  /** The last good answer, even if a later request failed. */
  last?: T;
  /** When it came. */
  answeredAt?: number;
  /** Why the newest request failed. */
  problem?: string;
  /** That of the newest request, if it failed and a server answered. */
  status?: number;
  /** Two or more in a row failed. One alone can be a request that a dying node took with it. */
  isFailing: boolean;
};

/**
 * Sends one request at a time, at most one in each period. After an answer that is final it stops,
 * until someone wakes it. Then it goes on for some seconds, whatever the answers are. `ask` and
 * `isFinal` must stay the same functions.
 */
export function usePolling<T>(
  ask: () => Promise<Answer<T>>,
  period: number,
  isFinal?: (answer: Answer<T>) => boolean,
) {
  const [polled, setPolled] = useState<Polled<T>>({ isFailing: false });
  const [round, setRound] = useState(0);
  const isAsleep = useRef(false);
  const awakeUntil = useRef(0);

  useEffect(() => {
    let stopped = false;
    let timer: number | undefined;
    isAsleep.current = false;
    async function poll() {
      const start = performance.now();
      const answer = await ask();
      if (stopped) {
        return;
      }
      const now = Date.now();
      setPolled(({ last, answeredAt, problem }) =>
        answer.ok
          ? { last: answer.body, answeredAt: now, isFailing: false }
          : {
              last,
              answeredAt,
              problem: answer.reason,
              status: answer.status,
              isFailing: problem !== undefined,
            },
      );
      if (isFinal?.(answer) && performance.now() >= awakeUntil.current) {
        isAsleep.current = true;
        return;
      }
      const passed = performance.now() - start;
      timer = window.setTimeout(() => void poll(), Math.max(0, period - passed));
    }
    void poll();
    return () => {
      stopped = true;
      window.clearTimeout(timer);
    };
  }, [ask, period, isFinal, round]);

  const wake = useCallback(() => {
    awakeUntil.current = performance.now() + AWAKE_AT_LEAST;
    if (!isAsleep.current) return;
    isAsleep.current = false;
    setRound((round) => round + 1);
  }, []);

  return { ...polled, wake };
}
