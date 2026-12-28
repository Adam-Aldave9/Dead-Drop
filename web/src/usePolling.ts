import { useCallback, useEffect, useRef, useState } from "react";

import type { Answer } from "./api";

type Polled<T> = {
  /** The last good answer, even if a later request failed. */
  last?: T;
  /** Why the newest request failed. */
  problem?: string;
  /** That of the newest request, if it failed and a server answered. */
  status?: number;
  /** How many requests in a row have failed. */
  failures: number;
};

/**
 * Sends one request at a time, at most one in each period. After an answer that is final it stops,
 * until someone wakes it. `ask` and `isFinal` must stay the same functions.
 */
export function usePolling<T>(
  ask: () => Promise<Answer<T>>,
  period: number,
  isFinal?: (answer: Answer<T>) => boolean,
) {
  const [polled, setPolled] = useState<Polled<T>>({ failures: 0 });
  const [round, setRound] = useState(0);
  const isAsleep = useRef(false);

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
      setPolled(({ last, failures }) =>
        answer.ok
          ? { last: answer.body, failures: 0 }
          : { last, problem: answer.reason, status: answer.status, failures: failures + 1 },
      );
      if (isFinal?.(answer)) {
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
    if (!isAsleep.current) return;
    isAsleep.current = false;
    setRound((round) => round + 1);
  }, []);

  return { ...polled, wake };
}
