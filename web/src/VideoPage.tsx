import { useCallback, useEffect, useState } from "react";

import { showVideo } from "./api";
import { formatDate, formatSize } from "./format";
import { NoVideo } from "./NoVideo";
import { OwnerBar } from "./OwnerBar";
import { forgetOwned } from "./owned";
import { Player } from "./Player";
import { isSettled } from "./processing";
import { useOwnerKey } from "./useOwnerKey";
import { usePolling } from "./usePolling";

const PERIOD = 2_000;
/** One alone can be a request that a dying node took with it. */
const FAILURES_TO_MENTION = 2;

export function VideoPage({ id }: { id: string }) {
  const { key, isKept, isWrong, settle } = useOwnerKey(id);
  const ask = useCallback(async () => {
    const answer = await showVideo(id, key);
    if (key && answer.ok) settle(key, answer.body);
    return answer;
  }, [id, key, settle]);
  const { last: video, problem, status, failures, wake } = usePolling(ask, PERIOD, isSettled);
  const [isDeleted, setIsDeleted] = useState(false);

  useEffect(() => {
    if (video) document.title = video.title;
  }, [video]);

  if (isDeleted) {
    return (
      <p className="message" role="status">
        The video is deleted, and its link no longer works.
      </p>
    );
  }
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
      {isWrong && (
        <p className="notice" role="alert">
          The key in this manage link does not belong to the video. You can watch it, but not delete
          it.
        </p>
      )}
      {key && video.yours && (
        <OwnerBar
          video={video}
          ownerKey={key}
          isKept={isKept}
          onDeleted={() => {
            forgetOwned(id);
            setIsDeleted(true);
          }}
          onRetry={wake}
        />
      )}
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
