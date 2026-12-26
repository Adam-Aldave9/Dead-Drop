import { type ClusterEvent, type Outbox, showTimeline, type Video } from "./api";
import { formatMoment, formatNumber } from "./format";
import { usePolling } from "./usePolling";
import { VideoTitle } from "./VideoTitle";

const PERIOD = 5_000;
const MOST_ROWS = 10;

type Props = {
  outbox: Outbox | null | undefined;
  isKafkaAway: boolean;
  /** `undefined` while it loads. */
  library: Video[] | undefined;
};

export function Timeline({ outbox, isKafkaAway, library }: Props) {
  const { last, problem } = usePolling(showTimeline, PERIOD);
  const events = problem ? undefined : last?.events;
  const dropped = outbox?.dropped ?? 0;
  return (
    <>
      {isKafkaAway && (
        <p role="status" className="note">
          Kafka is away, so new events show up later. Uploads, playback and repair go on.
        </p>
      )}
      {events && events.length > 0 && (
        <div className="table">
          <table>
            <thead>
              <tr>
                <th>Time</th>
                <th>Latest events</th>
              </tr>
            </thead>
            <tbody>
              {events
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
      {events && dropped > 0 && (
        <p className="note">
          These events have a gap. Lost while Kafka was away: {formatNumber(dropped)}.
        </p>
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
