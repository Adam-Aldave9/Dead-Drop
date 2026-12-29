import type { Video } from "../api";
import { formatMoment, formatNumber } from "../format";
import type { Polled } from "../usePolling";
import type { ClusterEvent, Timeline as Events } from "./api";
import { isAnalyticsAway } from "./faults";
import { VideoTitle } from "./VideoTitle";

const MOST_ROWS = 10;

type Props = {
  timeline: Polled<Events>;
  /** How many events were lost while Kafka was away. */
  dropped: number;
  /** `undefined` while it loads. */
  library: Video[] | undefined;
};

export function Timeline({ timeline, dropped, library }: Props) {
  const { last, problem, isFailing } = timeline;
  if (isAnalyticsAway(timeline)) {
    return <p>Only the analytics node knows the events, and it does not answer.</p>;
  }
  if (!last) {
    return <p>{problem ? `${problem} Trying again…` : "Loading…"}</p>;
  }
  return (
    <>
      {last.events.length === 0 ? (
        <p>Nothing has happened yet.</p>
      ) : (
        <div className={isFailing ? "table outdated" : "table"}>
          <table className="events">
            <thead>
              <tr>
                <th>Time</th>
                <th>Event</th>
              </tr>
            </thead>
            <tbody>
              {last.events
                .slice(-MOST_ROWS)
                .reverse()
                .map(({ at, change }, index) => (
                  <tr key={index}>
                    <td className="number">{formatMoment(at)}</td>
                    <td className="event">
                      <Change change={change} library={library} />
                    </td>
                  </tr>
                ))}
            </tbody>
          </table>
        </div>
      )}
      {dropped > 0 && (
        <p>These events have a gap. Lost while Kafka was away: {formatNumber(dropped)}.</p>
      )}
    </>
  );
}

function Change({ change, library }: { change: ClusterEvent; library: Video[] | undefined }) {
  if ("node_added" in change) return `Node ${change.node_added.node} joined`;
  if ("node_down" in change) return `Node ${change.node_down.node} went down`;
  if ("node_back" in change) return `Node ${change.node_back.node} came back`;
  if ("disk_replaced" in change) return `Node ${change.disk_replaced.node} has a new disk`;
  if ("video_hot" in change) return <>Hot: {title(change.video_hot.video)}</>;
  if ("video_cool" in change) return <>No longer hot: {title(change.video_cool.video)}</>;
  // A server that was updated after this page loaded can send others.
  return "Something that this page does not know";

  function title(id: string) {
    return <VideoTitle key={id} id={id} library={library} />;
  }
}
