import { useCallback, useEffect, useState } from "react";

import { Analytics } from "./Analytics";
import { downloadUrl, showAnalytics, showVideo, type VideoAnalytics } from "./api";
import { CopyLink, LinkField } from "./CopyLink";
import { Details } from "./Details";
import { formatDate, formatNumber, formatSize, formatViews } from "./format";
import { Icon } from "./Icons";
import { Manage } from "./Manage";
import { NoVideo } from "./NoVideo";
import { forgetOwned, linkTo, manageLinkTo } from "./owned";
import { Player } from "./Player";
import { isGone, isSettled } from "./processing";
import { RetryButton } from "./RetryButton";
import { Tabs } from "./Tabs";
import { useOwnerKey } from "./useOwnerKey";
import { usePlayback } from "./usePlayback";
import { usePolling } from "./usePolling";

const PERIOD = 2_000;
/** The server counts anew only every 10 seconds. */
const PERIOD_OF_COUNTS = 10_000;

export function VideoPage({ id }: { id: string }) {
  const { key, isKept, isWrong, settle } = useOwnerKey(id);
  const ask = useCallback(async () => {
    const answer = await showVideo(id, key);
    if (key && answer.ok) settle(key, answer.body);
    return answer;
  }, [id, key, settle]);
  const { last: video, problem, status, isFailing, wake } = usePolling(ask, PERIOD, isSettled);
  const count = useCallback(() => showAnalytics(id), [id]);
  const { last: analytics } = usePolling(count, PERIOD_OF_COUNTS, isGone);
  const playback = usePlayback(id);
  const [isDeleted, setIsDeleted] = useState(false);
  const [tab, setTab] = useState("Analytics");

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
  const ownerKey = video.yours ? key : undefined;
  return (
    <section>
      <Player
        video={video}
        playback={playback}
        retry={ownerKey && <RetryButton id={id} ownerKey={ownerKey} onRetry={wake} />}
        onTrouble={wake}
      />
      {isFailing && (
        <p className="notice" role="status">
          {problem} Trying again…
        </p>
      )}
      <div className="heading">
        <div>
          <h1>{video.title}</h1>
          <p className="quiet">
            {[
              ...(ownerKey ? ["Anyone with the link can watch and download"] : []),
              ...describeCounts(analytics),
              formatDate(video.created_at),
            ].join(" · ")}
          </p>
        </div>
        <div className="share">
          {ownerKey && <CopyLink label="Copy link" link={linkTo(id)} icon="link" />}
          <a className="button" href={downloadUrl(id)} download>
            <Icon name="download" />
            Download <span className="quiet">{formatSize(video.size)}</span>
          </a>
        </div>
      </div>
      {isWrong && (
        <p className="notice" role="alert">
          The key in this manage link does not belong to the video. You can watch it, but not delete
          it.
        </p>
      )}
      {ownerKey && !isKept && (
        <p className="warning" role="alert">
          This browser cannot remember that the video is yours. Keep this manage link, because only
          with it can you delete the video later:
          <LinkField label="Manage link" link={manageLinkTo(id, ownerKey)} />
        </p>
      )}
      <Tabs
        label="About this video"
        open={tab}
        onOpen={setTab}
        tabs={[
          { name: "Analytics", content: <Analytics analytics={analytics} /> },
          { name: "Details", content: <Details video={video} playback={playback} /> },
          ...(ownerKey
            ? [
                {
                  name: "Manage",
                  content: (
                    <Manage
                      video={video}
                      ownerKey={ownerKey}
                      onDeleted={() => {
                        forgetOwned(id);
                        setIsDeleted(true);
                      }}
                    />
                  ),
                },
              ]
            : []),
        ]}
      />
    </section>
  );
}

function describeCounts(analytics: VideoAnalytics | undefined) {
  if (!analytics) return [];
  const { views, viewers } = analytics;
  const all = formatViews(views);
  return viewers === null ? [all] : [all, `${formatNumber(viewers)} watching now`];
}
