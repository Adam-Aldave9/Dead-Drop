import type { VideoAnalytics } from "./api";
import { Facts } from "./Facts";
import { formatHours, formatNumber } from "./format";
import { Replays } from "./Replays";

/** `undefined` as long as nobody has answered. */
export function Analytics({ analytics }: { analytics: VideoAnalytics | undefined }) {
  if (!analytics) {
    return <p className="quiet">There are no numbers right now.</p>;
  }
  const { views, viewers, watched_seconds, plays } = analytics;
  return (
    <>
      <Facts
        facts={{
          Views: formatNumber(views),
          "Watching now": viewers === null ? undefined : formatNumber(viewers),
          "Time watched": formatHours(watched_seconds),
        }}
      />
      <Replays plays={plays} />
    </>
  );
}
