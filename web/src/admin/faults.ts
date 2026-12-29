import { formatId, formatMoment } from "../format";
import type { Polled } from "../usePolling";
import type { ClusterStatus, Health } from "./api";
import type { View } from "./useView";

/** Events also wait for a second or two while Kafka works. */
const LONGEST_USUAL_WAIT = 5_000;

const names = new Intl.ListFormat("en");

export type Fault = {
  what: string;
  effect?: string;
  /** Viewers or uploaders notice it. With any other, the cluster copes. */
  isSevere: boolean;
  link?: { view: View; text: string };
};

type Known = {
  cluster: Polled<ClusterStatus>;
  list: Polled<unknown>;
  events: Polled<unknown>;
};

/** The worst come first. Lost copies are not among them, because they are an alert. */
export function findFaults({ cluster, list, events }: Known): Fault[] {
  const faults = cluster.last ? findClusterFaults(cluster.last) : [];
  if (list.isFailing && list.answeredAt && !cluster.isFailing) {
    faults.unshift({
      what: `The list of videos is from ${formatMoment(list.answeredAt)}.`,
      effect: list.problem,
      isSevere: true,
    });
  }
  if (isAnalyticsAway(events)) {
    faults.push({
      what: "The analytics node does not answer.",
      effect: events.last
        ? "Viewers and events are missing, and views and stalls are old."
        : "Viewers, events, views and stalls are missing.",
      isSevere: false,
    });
  }
  return faults;
}

export function isAnalyticsAway(events: Polled<unknown>) {
  return events.isFailing && events.status === 503;
}

function findClusterFaults(status: ClusterStatus) {
  const { leader, nodes, missing, workers, outbox } = status;
  if (nodes.length === 0) {
    return [{ what: "No node is on the cluster map yet.", isSevere: true }];
  }
  const faults: Fault[] = [];
  if (leader === null) {
    faults.push({
      what: "There is no leader, so uploads and changes wait.",
      effect: "Playback goes on.",
      isSevere: true,
    });
  }
  faults.push(...findNodeFaults(status));
  if (missing.copies > missing.lost) {
    faults.push({
      what: "Some copies are missing.",
      effect: "The nodes are making new ones.",
      isSevere: false,
    });
  }
  // A new leader starts with an empty list of workers.
  const knowsWorkers = leader !== null && nodes.every(({ health }) => health !== "unknown");
  if (workers?.length === 0 && knowsWorkers) {
    faults.push({ what: "No worker is there, so new videos are not prepared.", isSevere: false });
  }
  const silent = workers?.filter(({ health }) => health !== "responding") ?? [];
  if (silent.length > 0) {
    const ids = silent.map(({ id }) => formatId(id));
    faults.push({ what: describe("Worker", ids, "not responding"), isSevere: false });
  }
  if ((outbox?.oldest_millis_ago ?? 0) > LONGEST_USUAL_WAIT) {
    faults.push({
      what: "Kafka is away, so new events show up later.",
      effect: "Uploads, playback and repair go on.",
      isSevere: false,
    });
  }
  return faults;
}

function findNodeFaults({ leader, nodes, missing }: ClusterStatus): Fault[] {
  const having = (health: Health) =>
    nodes.filter((node) => node.health === health).map(({ id }) => String(id));
  const down = having("down");
  const silent = having("not_responding");
  const affected = down.length + silent.length;
  if (affected === 0) return [];
  // The design promises this for one node only.
  const goesOn = affected === 1 && leader !== null && missing.lost === 0;
  return [
    {
      what: [
        ...(down.length > 0 ? [describe("Node", down, "down")] : []),
        ...(silent.length > 0 ? [describe("Node", silent, "not responding")] : []),
      ].join(" "),
      effect: goesOn ? "Playback and uploads go on." : undefined,
      isSevere: false,
      link: { view: "cluster", text: "Show nodes" },
    },
  ];
}

function describe(kind: string, ids: string[], state: string) {
  return ids.length === 1
    ? `${kind} ${ids[0]} is ${state}.`
    : `${kind}s ${names.format(ids)} are ${state}.`;
}
