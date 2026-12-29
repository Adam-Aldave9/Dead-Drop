import type { ReactNode } from "react";

import type { ProcessingStatus } from "./api";
import { formatNumber } from "./format";

type Props = {
  /** `null` if the gateway cannot find out right now. */
  status: ProcessingStatus | null;
  /** Whether the page has a player, with the original or with a version. */
  isWatchable: boolean;
  /** Shown after a failure. */
  retry: ReactNode;
};

/** Says what is still to come, or why nothing more will. */
export function Preparation({ status, isWatchable, retry }: Props) {
  switch (status?.state) {
    case undefined:
      return !isWatchable && <p className="message">This video is being prepared.</p>;
    case "not_started":
    case "running":
      return (
        <label className={isWatchable ? "notice" : "message"}>
          {isWatchable ? whatIsComing(status) : "This video is being prepared."}
          {describeSteps(status)}
          <progress
            value={status.jobs === null ? undefined : status.jobs_done}
            max={status.jobs ?? undefined}
          />
        </label>
      );
    case "failed":
      return <p className="notice">Not every version could be made.{retry}</p>;
    case "refused":
      return isWatchable ? (
        <p className="notice">There will be no other version of this video: {status.problem}.</p>
      ) : (
        <p className="message">This file cannot be played: {status.problem}.</p>
      );
    case "done":
      return null;
  }
}

function whatIsComing({ newest_version }: ProcessingStatus) {
  return newest_version
    ? "More versions of this video are coming."
    : "A version for slower connections is coming.";
}

function describeSteps({ jobs, jobs_done }: ProcessingStatus) {
  return jobs !== null && ` ${formatNumber(jobs_done)} of ${formatNumber(jobs)} steps are done.`;
}
