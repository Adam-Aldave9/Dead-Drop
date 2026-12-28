import { useCallback, useEffect, useState } from "react";

import { Analytics } from "./Analytics";
import { showAnalytics, showVideo, type VideoAnalytics } from "./api";
import { Details } from "./Details";
import { formatDate, formatNumber } from "./format";
import { NoVideo } from "./NoVideo";
import { OwnerBar } from "./OwnerBar";
import { forgetOwned } from "./owned";
import { Player } from "./Player";
import { isGone, isSettled } from "./processing";
import { Tabs } from "./Tabs";
import { useOwnerKey } from "./useOwnerKey";
import { usePlayback } from "./usePlayback";
import { usePolling } from "./usePolling";

const PERIOD = 2_000;
/** The server counts anew only every 10 seconds. */
const PERIOD_OF_COUNTS = 10_000;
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
  const count = useCallback(() => showAnalytics(id), [id]);
  const { last: analytics } = usePolling(count, PERIOD_OF_COUNTS, isGone);
  const playback = usePlayback(id);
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
      <Player video={video} playback={playback} onTrouble={wake} />
      {failures >= FAILURES_TO_MENTION && (
        <p className="notice" role="status">
          {problem} Trying again…
        </p>
      )}
      <h1>{video.title}</h1>
      <p className="quiet">
        {[...describeCounts(analytics), formatDate(video.created_at)].join(" · ")}
      </p>
      <Tabs
        label="About this video"
        tabs={[
          { name: "Analytics", content: <Analytics analytics={analytics} /> },
          { name: "Details", content: <Details video={video} playback={playback} /> },
        ]}
      />
    </section>
  );
}

function describeCounts(analytics: VideoAnalytics | undefined) {
  if (!analytics) return [];
  const { views, viewers } = analytics;
  const all = views === 1 ? "1 view" : `${formatNumber(views)} views`;
  return viewers === null ? [all] : [all, `${formatNumber(viewers)} watching now`];
}
