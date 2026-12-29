import { useCallback, useEffect, useRef, useState } from "react";
import { flushSync } from "react-dom";

const VIEWS = ["videos", "failed", "cluster"] as const;

export type View = (typeof VIEWS)[number];

/** What is open stands in the address, so that a reload or a bookmark opens it again. */
export function useView() {
  const [view, setView] = useState(readView);
  const panel = useRef<HTMLDivElement>(null);

  useEffect(() => {
    // The focus goes along with a link, as it would to another page.
    const follow = () => {
      flushSync(() => setView(readView()));
      panel.current?.focus({ preventScroll: true });
      panel.current?.scrollIntoView({ block: "nearest" });
    };
    window.addEventListener("hashchange", follow);
    return () => window.removeEventListener("hashchange", follow);
  }, []);

  const open = useCallback((next: View) => {
    window.history.replaceState(null, "", `#${next}`);
    setView(next);
  }, []);

  return { view, open, panel };
}

function readView(): View {
  const name = window.location.hash.slice(1);
  return VIEWS.find((view) => view === name) ?? "videos";
}
