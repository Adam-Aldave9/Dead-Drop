import { useEffect, useState } from "react";

import type { Answer } from "./api";

type Polled<T> = {
  /** The last good answer, even if a later request failed. */
  last?: T;
  /** Why the newest request failed. */
  problem?: string;
};

/** Sends one request at a time, at most one in each period. `ask` must stay the same function. */
export function usePolling<T>(ask: () => Promise<Answer<T>>, period: number) {
  const [polled, setPolled] = useState<Polled<T>>({});

  useEffect(() => {
    let stopped = false;
    let timer: number | undefined;
    async function poll() {
      const start = performance.now();
      const answer = await ask();
      if (stopped) {
        return;
      }
      setPolled(({ last }) => (answer.ok ? { last: answer.body } : { last, problem: answer.reason }));
      const passed = performance.now() - start;
      timer = window.setTimeout(() => void poll(), Math.max(0, period - passed));
    }
    void poll();
    return () => {
      stopped = true;
      window.clearTimeout(timer);
    };
  }, [ask, period]);

  return polled;
}
