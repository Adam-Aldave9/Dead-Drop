import { useState } from "react";

import { type ClusterStatus, type NodeStatus, showCluster, type Video } from "./api";
import { formatAge, formatNumber, formatSize, formatTime } from "./format";
import { HealthCell } from "./HealthCell";
import { HotVideos } from "./HotVideos";
import { Timeline } from "./Timeline";
import { usePolling } from "./usePolling";
import { Workers } from "./Workers";

const PERIOD = 1_000;
/** Events also wait for a moment while Kafka works. */
const ANSWERS_UNTIL_AWAY = 5;

type Props = {
  /** For how many seconds the player can go on without the cluster. */
  buffer: number | undefined;
  /** `undefined` while it loads. */
  library: Video[] | undefined;
};

export function Cluster({ buffer, library }: Props) {
  const { last: status, problem } = usePolling(showCluster, PERIOD);
  const isKafkaAway = useAnswersWithWaitingEvents(status) >= ANSWERS_UNTIL_AWAY;

  return (
    <aside aria-labelledby="cluster">
      <h2 id="cluster">Cluster</h2>
      <p role="status">{summary(status, problem)}</p>
      {buffer !== undefined && <p>Seconds loaded ahead in the player: {formatNumber(buffer)}</p>}
      {status && status.missing.lost > 0 && (
        <p role="alert" className="alert">
          <span aria-hidden="true">✕</span> Some videos cannot be played in full. Missing copies that
          no other node can supply: {formatNumber(status.missing.lost)}.
        </p>
      )}
      {status && status.nodes.length > 0 && (
        <div className={problem ? "table outdated" : "table"}>
          <table>
            <thead>
              <tr>
                <th>Node</th>
                <th>State</th>
                <th>Address</th>
                <th className="number">Last check-in</th>
                <th className="number">Chunks</th>
                <th className="number">Stored</th>
                <th className="number">Missing</th>
                <th className="number">Clock</th>
                <th>Reads in 10 seconds</th>
              </tr>
            </thead>
            <tbody>
              {status.nodes.map((node) => (
                <NodeRow key={node.id} node={node} status={status} />
              ))}
            </tbody>
          </table>
        </div>
      )}
      {status?.hot_videos && status.leader !== null && (
        <HotVideos
          hotVideos={status.hot_videos}
          library={library}
          areOutdated={problem !== undefined}
        />
      )}
      {status?.workers && status.leader !== null && (
        <Workers workers={status.workers} areOutdated={problem !== undefined} />
      )}
      <Timeline outbox={status?.outbox} isKafkaAway={isKafkaAway} library={library} />
    </aside>
  );
}

/** How many answers in a row, up to this one. */
function useAnswersWithWaitingEvents(status: ClusterStatus | undefined) {
  const [counted, setCounted] = useState({ status, answers: 0 });
  if (status !== counted.status) {
    const isWaiting = (status?.outbox?.waiting ?? 0) > 0;
    setCounted({ status, answers: isWaiting ? counted.answers + 1 : 0 });
  }
  return counted.answers;
}

function summary(status: ClusterStatus | undefined, problem: string | undefined) {
  if (problem) {
    return status ? `${problem} This is the last answer.` : problem;
  }
  if (!status) {
    return "Loading…";
  }
  const map = `Cluster map ${status.epoch}`;
  if (status.nodes.length === 0) {
    return `${map}. No node is on it.`;
  }
  return status.leader === null
    ? `${map}. There is no leader, so this is only what one node knows by itself.`
    : `${map}. Node ${status.leader} leads. Missing copies: ${formatNumber(status.missing.copies)}.`;
}

function NodeRow({ node, status }: { node: NodeStatus; status: ClusterStatus }) {
  const last = node.last_check_in;
  const leads = node.id === status.leader;
  return (
    <tr>
      <th scope="row">
        {node.id}
        {leads && <small> leader</small>}
      </th>
      <HealthCell health={node.health} />
      <td>{node.address}</td>
      <td className="number">{last ? formatAge(last.millis_ago) : "–"}</td>
      <td className="number">{last ? formatNumber(last.chunks) : "–"}</td>
      <td className="number">{last ? formatSize(last.bytes) : "–"}</td>
      <td className="number">{last?.missing ? formatNumber(last.missing.copies) : "–"}</td>
      <td className="number">
        {last && !leads ? formatTime(last.clock_ahead_millis, "exceptZero") : "–"}
      </td>
      <td>{last ? <Reads reads={last.recent_reads} of={totalReads(status)} /> : "–"}</td>
    </tr>
  );
}

/** The bar is the node's share of all reads, so it shows them move to other nodes. */
function Reads({ reads, of }: { reads: number; of: number }) {
  const share = of > 0 ? (reads / of) * 100 : 0;
  return (
    <div className="reads">
      <span className="number">{formatNumber(reads)}</span>
      <div className="track">
        <div style={{ width: `${share}%` }} />
      </div>
    </div>
  );
}

function totalReads(status: ClusterStatus) {
  return status.nodes.reduce(
    (total, node) => total + (node.last_check_in?.recent_reads ?? 0),
    0,
  );
}
