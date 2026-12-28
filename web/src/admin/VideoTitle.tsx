import { useEffect, useState } from "react";

import { showVideo, type Video } from "../api";

/** Enough of an ID to tell videos apart. */
const SHORT = 8;

type Props = {
  id: string;
  /** `undefined` while it loads. */
  library: Video[] | undefined;
};

/** The library is a few seconds old, so a newer video is not in it. */
export function VideoTitle({ id, library }: Props) {
  const [answer, setAnswer] = useState<string>();
  const known = library?.find((video) => video.id === id)?.title;
  const isNew = library !== undefined && known === undefined;

  useEffect(() => {
    if (isNew) {
      void showVideo(id).then((video) => video.ok && setAnswer(video.body.title));
    }
  }, [id, isNew]);

  return known ?? answer ?? id.slice(0, SHORT);
}
