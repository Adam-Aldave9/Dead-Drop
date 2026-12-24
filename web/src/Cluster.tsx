import { useEffect, useState } from "react";

import { type ClusterStatus, type NodeStatus, showCluster } from "./api";
import { formatNumber, formatSize, formatTime } from "./format";

const PERIOD = 1_000;
/** Nodes check in once a second, so a younger check-in says nothing. */
const JUST_NOW = 2_000;

const HEALTH = {
  responding: { mark: "●", text: "Responding" },
  not_responding: { mark: "✕", text: "Not responding" },
  down: { mark: "✕", text: "Down" },
  unknown: { mark: "○", text: "Unknown" },
} as const;

export function Cluster() {
  const [status, setStatus] = useState<ClusterStatus>();
  const [problem, setProblem] = useState<string>();

  useEffect(() => {
    let stopped = false;
    let timer: number | undefined;
    async function ask() {
      const start = performance.now();
      const answer = await showCluster();
      if (stopped) {
        return;
      }
      if (answer.ok) {
        setStatus(answer.body);
      }
      setProblem(answer.ok ? undefined : answer.reason);
      const passed = performance.now() - start;
      timer = window.setTimeout(() => void ask(), Math.max(0, PERIOD - passed));
    }
    void ask();
    return () => {
      stopped = true;
      window.clearTimeout(timer);
    };
  }, []);

  return (
    <aside aria-labelledby="cluster">
      <h2 id="cluster">Cluster</h2>
      <p role="status">{summary(status, problem)}</p>
      {status && status.missing.lost > 0 && (
        <p role="alert" className="alert">
          <span aria-hidden="true">✕</span> Some videos cannot be played in full. Missing copies that
          no other node can supply: {formatNumber(status.missing.lost)}.
        </p>
      )}
      {status && status.nodes.length > 0 && (
        <div className={problem ? "nodes outdated" : "nodes"}>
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
    </aside>
  );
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
  const { mark, text } = HEALTH[node.health];
  return (
    <tr>
      <th scope="row">
        {node.id}
        {leads && <small> leader</small>}
      </th>
      <td className={node.health}>
        <span aria-hidden="true">{mark}</span> {text}
      </td>
      <td>{node.address}</td>
      <td className="number">{last ? age(last.millis_ago) : "–"}</td>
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

function age(millis: number) {
  return millis < JUST_NOW ? "just now" : `${formatTime(millis)} ago`;
}
