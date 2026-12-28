import { useCallback, useState } from "react";

import type { VideoDetails } from "./api";
import { findOwned, forgetOwned, keepOwned, takeKeyFromAddress } from "./owned";

const fromAddress = takeKeyFromAddress();

/** The key for this video from the manage link, or the one that this browser has saved. */
export function useOwnerKey(id: string) {
  const [key, setKey] = useState(() => {
    const saved = findOwned(id)?.key;
    // Saved before anyone knows whether it fits, because the address does not have it any more.
    if (fromAddress && !saved) keepOwned({ id, key: fromAddress, title: "", addedAt: Date.now() });
    return fromAddress ?? saved;
  });
  const [isKept, setIsKept] = useState(true);
  const [isWrong, setIsWrong] = useState(false);

  /** Takes what the server says about a key. */
  const settle = useCallback(
    (key: string, { title, created_at: addedAt, yours }: VideoDetails) => {
      if (yours) {
        setIsKept(keepOwned({ id, key, title, addedAt }));
        return;
      }
      if (findOwned(id)?.key === key) forgetOwned(id);
      setIsWrong(key === fromAddress);
      setKey(findOwned(id)?.key);
    },
    [id],
  );

  return { key, isKept, isWrong, settle };
}
