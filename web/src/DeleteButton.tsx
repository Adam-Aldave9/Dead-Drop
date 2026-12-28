import { useState } from "react";

import type { Answer } from "./api";

type Props = {
  /** The title of the video, for people who cannot see where the button is. */
  title: string;
  remove: () => Promise<Answer<undefined>>;
  onDeleted: () => void;
};

/** Asks once more before it deletes. */
export function DeleteButton({ title, remove, onDeleted }: Props) {
  const [step, setStep] = useState<"start" | "asking" | "deleting">("start");
  const [problem, setProblem] = useState<string>();

  async function confirm() {
    setStep("deleting");
    const answer = await remove();
    if (answer.ok) {
      onDeleted();
      return;
    }
    setProblem(answer.reason);
    setStep("asking");
  }

  if (step === "start") {
    return (
      <button type="button" aria-label={`Delete ${title}`} onClick={() => setStep("asking")}>
        Delete
      </button>
    );
  }
  return (
    <span className="question" role="group" aria-label={`Delete ${title}`}>
      <span role="status">
        {step === "deleting" ? "Deleting…" : (problem ?? "Delete this video for good?")}
      </span>
      <button type="button" disabled={step === "deleting"} onClick={() => void confirm()}>
        {problem ? "Try again" : "Yes, delete it"}
      </button>
      <button
        type="button"
        autoFocus
        disabled={step === "deleting"}
        onClick={() => {
          setProblem(undefined);
          setStep("start");
        }}
      >
        Keep it
      </button>
    </span>
  );
}
