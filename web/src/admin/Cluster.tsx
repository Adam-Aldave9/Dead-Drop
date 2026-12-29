import type { Video } from "../api";
import { formatAge, formatNumber, formatSize, formatTime } from "../format";
import type { Polled } from "../usePolling";
import type { ClusterStatus, NodeStatus, Timeline as Events } from "./api";
import { HealthCell } from "./HealthCell";
import { HotVideos } from "./HotVideos";
import { Timeline } from "./Timeline";
import { Workers } from "./Workers";

type Props = {
  cluster: Polled<ClusterStatus>;
  timeline: Polled<Events>;
  /** `undefined` while it loads. */
  library: Video[] | undefined;
};

export function Cluster({ cluster, timeline, library }: Props) {
  const { last: status, problem, isFailing } = cluster;
  if (!status) {
    return <p>{problem ? `${problem} Trying again…` : "Loading…"}</p>;
  }
  const { leader, workers, hot_videos: hotVideos, outbox } = status;
  const isUnknown = leader === null && <p>Only a leader knows this, and there is none.</p>;
  return (
    <>
      <section aria-labelledby="nodes">
        <h2 id="nodes">Nodes</h2>
        <p>{describeMap(status)}</p>
        {status.nodes.length > 0 && <Nodes status={status} areOutdated={isFailing} />}
      </section>
      {workers && (
        <section aria-labelledby="workers">
          <h2 id="workers">Workers</h2>
          {isUnknown || <Workers workers={workers} areOutdated={isFailing} />}
        </section>
      )}
      <div className="pair">
        <section aria-labelledby="events">
          <h2 id="events">Latest events</h2>
          <Timeline timeline={timeline} dropped={outbox?.dropped ?? 0} library={library} />
        </section>
        {hotVideos && (
          <section aria-labelledby="hot">
            <h2 id="hot">Hot videos</h2>
            {isUnknown || (
              <HotVideos hotVideos={hotVideos} library={library} areOutdated={isFailing} />
            )}
          </section>
        )}
      </div>
    </>
  );
}

function describeMap({ epoch, leader, nodes }: ClusterStatus) {
  const map = `Cluster map ${epoch}.`;
  if (nodes.length === 0) {
    return `${map} No node is on it.`;
  }
  return leader === null
    ? `There is no leader, so this is only what one node knows by itself. ${map}`
    : `Node ${leader} leads. ${map}`;
}

function Nodes({ status, areOutdated }: { status: ClusterStatus; areOutdated: boolean }) {
  return (
    <div className={areOutdated ? "table outdated" : "table"}>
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
  );
}

function NodeRow({ node, status }: { node: NodeStatus; status: ClusterStatus }) {
  const last = node.last_check_in;
  const leads = node.id === status.leader;
  return (
    <tr>
      <th scope="row" data-label="Node">
        {node.id}
        {leads && <small> leader</small>}
      </th>
      <HealthCell health={node.health} />
      <td data-label="Address">{node.address}</td>
      <td className="number" data-label="Last check-in">
        {last ? formatAge(last.millis_ago) : "–"}
      </td>
      <td className="number" data-label="Chunks">
        {last ? formatNumber(last.chunks) : "–"}
      </td>
      <td className="number" data-label="Stored">
        {last ? formatSize(last.bytes) : "–"}
      </td>
      <td className="number" data-label="Missing">
        {last?.missing ? formatNumber(last.missing.copies) : "–"}
      </td>
      <td className="number" data-label="Clock">
        {last && !leads ? formatTime(last.clock_ahead_millis, "exceptZero") : "–"}
      </td>
      <td className="share" data-label="Reads in 10 seconds">
        {last ? <Reads reads={last.recent_reads} of={totalReads(status)} /> : "–"}
      </td>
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
