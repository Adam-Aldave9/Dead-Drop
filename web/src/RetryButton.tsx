import { useState } from "react";

import { startProcessing } from "./api";

type Props = { id: string; ownerKey: string; onRetry: () => void };

/** Prepares a video again. Only its uploader may do that. */
export function RetryButton({ id, ownerKey, onRetry }: Props) {
  const [problem, setProblem] = useState<string>();

  async function repeat() {
    const answer = await startProcessing(id, ownerKey);
    setProblem(answer.ok ? undefined : answer.reason);
    onRetry();
  }

  return (
    <>
      <button type="button" onClick={() => void repeat()}>
        Try again
      </button>
      {problem && <span role="alert">{problem}</span>}
    </>
  );
}
