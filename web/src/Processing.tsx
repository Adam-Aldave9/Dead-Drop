import { useState } from "react";

import { type ProcessingStatus, startProcessing } from "./api";
import { formatNumber } from "./format";
import { Problem } from "./Problem";

type Props = { id: string; status: ProcessingStatus };

export function Processing({ id, status: { state, jobs_done, jobs, problem } }: Props) {
  return (
    <>
      {state === "not_started" && (
        <p className="notice">The processing of this video has not started yet.</p>
      )}
      {state === "running" && (
        <label className="notice">
          {jobs === null
            ? "Looking at the file before processing it…"
            : `Processing this video: ${formatNumber(jobs_done)} of ${formatNumber(jobs)} steps are done.`}
          <progress value={jobs === null ? undefined : jobs_done} max={jobs ?? undefined} />
        </label>
      )}
      {problem && state === "refused" && (
        <p className="message">This file cannot be processed: {problem}</p>
      )}
      {problem && state !== "refused" && <FailedStep id={id} problem={problem} />}
    </>
  );
}

function FailedStep({ id, problem }: { id: string; problem: string }) {
  const [unanswered, setUnanswered] = useState<string>();

  async function repeat() {
    const answer = await startProcessing(id);
    setUnanswered(answer.ok ? undefined : answer.reason);
  }

  return (
    <Problem
      reason={unanswered ?? `A step of the processing failed: ${problem}`}
      onRetry={() => void repeat()}
    />
  );
}
