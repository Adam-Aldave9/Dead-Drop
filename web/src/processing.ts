import type { Answer, ProcessingStatus, VideoDetails } from "./api";

/** Without a status, nobody can say right now, so it may still be going on. */
export function isBeingPrepared(status: ProcessingStatus | null) {
  return !status || status.state === "not_started" || status.state === "running";
}

/** Whether asking again would bring nothing new. A deleted video never comes back. */
export function isSettled(answer: Answer<VideoDetails>) {
  return answer.ok ? !isBeingPrepared(answer.body.processing) : answer.status === 404;
}
