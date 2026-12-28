import { useCallback, useEffect, useState } from "react";

import type { VideoDetails } from "./api";
import { findOwned, forgetOwned, keepOwned, takeKeyFromAddress } from "./owned";

const atStart = takeKeyFromAddress();

/** The key for this video from the manage link, or the one that this browser has saved. */
export function useOwnerKey(id: string) {
  const [fromAddress, setFromAddress] = useState(atStart);
  const [key, setKey] = useState(() => (atStart ? keepNew(id, atStart) : findOwned(id)?.key));
  const [isKept, setIsKept] = useState(true);
  const [isWrong, setIsWrong] = useState(false);

  useEffect(() => {
    // A tab that already shows the video does not load again when its manage link is opened.
    const onHashChange = () => {
      const given = takeKeyFromAddress();
      if (!given) return;
      setFromAddress(given);
      setKey(keepNew(id, given));
    };
    window.addEventListener("hashchange", onHashChange);
    return () => window.removeEventListener("hashchange", onHashChange);
  }, [id]);

  /** Takes what the server says about a key. */
  const settle = useCallback(
    (key: string, { title, created_at: addedAt, yours }: VideoDetails) => {
      if (yours) {
        setIsKept(keepOwned({ id, key, title, addedAt }));
        setIsWrong(false);
        return;
      }
      if (findOwned(id)?.key === key) forgetOwned(id);
      setIsWrong(key === fromAddress);
      setKey((current) => (current === key ? findOwned(id)?.key : current));
    },
    [id, fromAddress],
  );

  return { key, isKept, isWrong, settle };
}

/** Saved before anyone knows whether it fits, because the address does not have it any more. */
function keepNew(id: string, key: string) {
  if (!findOwned(id)) keepOwned({ id, key, title: "", addedAt: Date.now() });
  return key;
}
