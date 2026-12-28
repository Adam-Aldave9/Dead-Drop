import { useCallback, useEffect } from "react";

import { showVideo } from "./api";
import { formatDate, formatSize } from "./format";
import { NoVideo } from "./NoVideo";
import { Player } from "./Player";
import { isSettled } from "./processing";
import { usePolling } from "./usePolling";

const PERIOD = 2_000;
/** One alone can be a request that a dying node took with it. */
const FAILURES_TO_MENTION = 2;

export function VideoPage({ id }: { id: string }) {
  const ask = useCallback(() => showVideo(id), [id]);
  const { last: video, problem, status, failures, wake } = usePolling(ask, PERIOD, isSettled);

  useEffect(() => {
    if (video) document.title = video.title;
  }, [video]);

  if (status === 404) {
    return <NoVideo />;
  }
  if (!video) {
    return (
      <p className="message" role="status">
        {problem ? `${problem} Trying again…` : "Loading…"}
      </p>
    );
  }
  return (
    <section>
      <Player video={video} onTrouble={wake} />
      {failures >= FAILURES_TO_MENTION && (
        <p className="notice" role="status">
          {problem} Trying again…
        </p>
      )}
      <h1>{video.title}</h1>
      <p className="quiet">
        {formatSize(video.size)} · {formatDate(video.created_at)}
      </p>
    </section>
  );
}
