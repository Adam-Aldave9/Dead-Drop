import { type RefObject, useEffect, useState } from "react";

/** An iPhone can only show the video itself in full screen, with its own controls. */
type AppleVideo = HTMLVideoElement & { webkitEnterFullscreen?: () => void };

export function useFullScreen(
  box: RefObject<HTMLElement | null>,
  player: RefObject<HTMLVideoElement | null>,
) {
  const [isFull, setIsFull] = useState(false);

  useEffect(() => {
    const listening = new AbortController();
    const look = () => setIsFull(document.fullscreenElement === box.current);
    document.addEventListener("fullscreenchange", look, { signal: listening.signal });
    return () => listening.abort();
  }, [box]);

  function toggle() {
    if (isFull) {
      document.exitFullscreen().catch(() => undefined);
    } else if (document.fullscreenEnabled) {
      box.current?.requestFullscreen().catch(() => undefined);
    } else {
      const video: AppleVideo | null = player.current;
      video?.webkitEnterFullscreen?.();
    }
  }

  return { isFull, toggle };
}
