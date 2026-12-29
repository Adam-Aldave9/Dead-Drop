import type { ReactNode } from "react";

import { Facts } from "../Facts";
import { formatMoment, formatNumber, formatVideos } from "../format";
import type { Polled } from "../usePolling";
import type { ClusterStatus, Health } from "./api";
import type { Fault } from "./faults";

type Props = {
  cluster: Polled<ClusterStatus>;
  /** The worst come first. */
  faults: Fault[];
  /** How many videos in the list have failed. The cluster can be healthy all the same. */
  failedVideos: number;
};

/** Says whether anything is wrong, before all details. */
export function Summary({ cluster, faults, failedVideos }: Props) {
  const { last: status, answeredAt, problem, isFailing } = cluster;
  const severe = faults.filter(({ isSevere }) => isSevere);
  const mild = faults.filter(({ isSevere }) => !isSevere);
  const lost = status?.missing.lost ?? 0;
  const isUnreachable = isFailing || (!status && problem !== undefined);
  const isSevere = isUnreachable || lost > 0 || severe.length > 0;
  const isCalm = !isSevere && mild.length === 0;
  // A new leader has not heard from every node yet.
  const isHealthy = isCalm && status?.nodes.every(({ health }) => health === "responding");
  const isMild = mild.length > 0 || failedVideos > 0;
  const tone = isSevere ? "severe" : isMild ? "mild" : isHealthy ? "good" : "unsure";

  return (
    <section className={`summary ${tone}`} aria-label="Health">
      <div role="status" aria-atomic="false">
        {isUnreachable && (
          <Line tone="severe" mark="✕" what={problem}>
            {answeredAt
              ? `This is the last answer, from ${formatMoment(answeredAt)}.`
              : "Trying again…"}
          </Line>
        )}
        {severe.map(show)}
      </div>
      {lost > 0 && (
        <Line
          role="alert"
          tone={isFailing ? "outdated" : "severe"}
          mark="✕"
          what="Some videos cannot be played in full."
        >
          Missing copies that no other node can supply: {formatNumber(lost)}.
        </Line>
      )}
      <div role="status" aria-atomic="false">
        {mild.map(show)}
        {isHealthy && <Line tone="good" mark="●" what="The cluster is healthy." />}
        {isCalm && !isHealthy && <Line tone="unsure" mark="○" what="Checking the cluster…" />}
        {failedVideos > 0 &&
          show({
            what: `${formatVideos(failedVideos)} in the list failed.`,
            isSevere: false,
            link: { view: "failed", text: failedVideos === 1 ? "Show it" : "Show them" },
          })}
      </div>
      <div className={isFailing ? "outdated" : undefined}>
        <Facts facts={count(status)} />
      </div>
    </section>
  );

  function show({ what, effect, isSevere, link }: Fault) {
    const tone = isSevere ? "severe" : "mild";
    return (
      <Line
        key={what}
        tone={isFailing ? "outdated" : tone}
        mark={isSevere ? "✕" : "!"}
        what={what}
      >
        {effect} {link && <a href={`#${link.view}`}>{link.text}</a>}
      </Line>
    );
  }
}

type LineProps = {
  role?: "alert";
  tone: "severe" | "mild" | "good" | "unsure" | "outdated";
  mark: string;
  what: string | undefined;
  children?: ReactNode;
};

function Line({ role, tone, mark, what, children }: LineProps) {
  return (
    <p role={role} className={tone}>
      <span aria-hidden="true">{mark}</span>
      <span>
        <strong>{what}</strong> {children}
      </span>
    </p>
  );
}

/** Without a leader, nobody knows more than a part of it. */
function count(status: ClusterStatus | undefined) {
  if (!status || status.leader === null) {
    return {
      "Nodes responding": "–",
      "Missing copies": "–",
      "Workers responding": "–",
      Leader: status ? "None" : "–",
    };
  }
  const { nodes, missing, workers, leader } = status;
  return {
    "Nodes responding": countResponding(nodes),
    "Missing copies": formatNumber(missing.copies),
    "Workers responding": workers && countResponding(workers),
    Leader: `Node ${leader}`,
  };
}

function countResponding(all: { health: Health }[]) {
  const responding = all.filter(({ health }) => health === "responding").length;
  return `${formatNumber(responding)} of ${formatNumber(all.length)}`;
}
