import { useCallback, useEffect, useRef, useState } from "react";

import {
  deleteVideo,
  type ProcessingStatus,
  showAnalytics,
  showVideo,
  startProcessing,
  type Video,
  type VideoAnalytics,
} from "../api";
import { formatDate, formatNumber, formatSize } from "../format";
import { isSettled } from "../processing";
import { usePolling } from "../usePolling";
import { DeleteDialog } from "./DeleteDialog";
import { FleetingButton } from "./FleetingButton";
import { useFocusHeir } from "./useFocusHeir";

const PERIOD = 5_000;
/** The server counts anew only every 10 seconds. */
const PERIOD_OF_COUNTS = 10_000;

type Props = {
  video: Video;
  isHidden: boolean;
  areCountsOutdated: boolean;
  onFailed: (id: string, hasFailed: boolean) => void;
  /** Says it above the list too, because a search can take the row away meanwhile. */
  onNews: (news: string) => void;
  onDeleted: () => void;
};

export function VideoRow(props: Props) {
  const { video, isHidden, areCountsOutdated, onFailed, onNews, onDeleted } = props;
  const { id, title, size, created_at } = video;
  const ask = useCallback(() => showVideo(id), [id]);
  const { last, answeredAt = 0, wake } = usePolling(ask, PERIOD, isSettled);
  const count = useCallback(() => showAnalytics(id), [id]);
  const { last: analytics } = usePolling(count, PERIOD_OF_COUNTS);
  const [problem, setProblem] = useState<string>();
  const [deletion, setDeletion] = useState<"none" | "asking" | "running">("none");
  // It counts as repeated only once the server has said what became of it.
  const [repeatedAt, setRepeatedAt] = useState(0);
  const isRepeating = repeatedAt > answeredAt;
  const retry = isRepeating ? "Trying again…" : "Try again";
  const row = useRef<HTMLTableRowElement>(null);
  const deleteButton = useRef<HTMLButtonElement>(null);
  const state = last?.processing?.state;
  const stalls = describeStalls(analytics);
  const age = areCountsOutdated ? "outdated" : "";

  useFocusHeir(row, findNeighbor);
  useEffect(() => {
    if (state) onFailed(id, state === "failed");
  }, [id, state, onFailed]);

  async function repeat() {
    if (isRepeating) return;
    setRepeatedAt(Number.POSITIVE_INFINITY);
    const answer = await startProcessing(id);
    setRepeatedAt(answer.ok ? Date.now() : 0);
    report("could not be started again", answer.ok ? undefined : answer.reason);
    wake();
  }

  async function remove() {
    setDeletion("running");
    onNews(`Deleting ${title}…`);
    const answer = await deleteVideo(id);
    if (answer.ok) {
      onNews(`${title} is deleted.`);
      onDeleted();
      return;
    }
    setDeletion("none");
    report("could not be deleted", answer.reason);
  }

  function report(what: string, reason: string | undefined) {
    setProblem(reason && `It ${what}. ${reason}`);
    if (reason) onNews(`${title} ${what}. ${reason}`);
  }

  return (
    <tr ref={row} hidden={isHidden}>
      <th scope="row" className="title" title={`${title}\n${id}`}>
        <a href={`/f/${id}`}>{title}</a>
      </th>
      <td className="state" tabIndex={-1}>
        {(state === "failed" || state === "refused") && <span aria-hidden="true">✕ </span>}
        {describe(last?.processing)}
        {state === "failed" && (
          <FleetingButton
            findHeir={findCell}
            aria-label={`${retry}: ${title}`}
            aria-disabled={isRepeating}
            onClick={() => void repeat()}
          >
            {retry}
          </FleetingButton>
        )}
        {problem && <p>{problem}</p>}
      </td>
      <td
        className={`views number ${age}`}
        data-unit={analytics && (analytics.views === 1 ? "view" : "views")}
      >
        {analytics ? formatNumber(analytics.views) : "–"}
      </td>
      <td className={`stalls number ${age}`} data-unit={stalls && "stalls per hour"}>
        {stalls ?? "–"}
      </td>
      <td className="size number">{formatSize(size)}</td>
      <td className="date">{formatDate(created_at)}</td>
      <td className="delete">
        <button
          ref={deleteButton}
          type="button"
          className="button"
          aria-label={deletion === "running" ? `Deleting ${title}…` : `Delete ${title}`}
          aria-disabled={deletion === "running"}
          onClick={() => deletion === "none" && setDeletion("asking")}
        >
          {deletion === "running" ? "Deleting…" : "Delete"}
        </button>
        {deletion === "asking" && (
          <DeleteDialog
            video={video}
            views={analytics?.views}
            onClose={(isConfirmed) => {
              if (isConfirmed) void remove();
              else setDeletion("none");
              // Safari does not do it by itself.
              deleteButton.current?.focus();
            }}
          />
        )}
      </td>
    </tr>
  );
}

/** The next video, or the one before it. If there is none, the list itself. */
function findNeighbor(row: HTMLElement) {
  const rows = [...(row.parentElement?.querySelectorAll<HTMLElement>("tr:not([hidden])") ?? [])];
  const place = rows.indexOf(row);
  const neighbor = rows[place + 1] ?? rows[place - 1];
  return (
    neighbor?.querySelector<HTMLElement>(".delete button") ??
    row.closest<HTMLElement>('[role="tabpanel"]')
  );
}

/** It says what became of the video. */
function findCell(button: HTMLElement) {
  return button.closest("td");
}

function describeStalls(analytics: VideoAnalytics | undefined) {
  if (!analytics || analytics.watched_seconds === 0) return undefined;
  const each = analytics.stalls / (analytics.watched_seconds / 3_600);
  return new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 }).format(each);
}

/** `null` if the gateway cannot find out right now, and `undefined` before its first answer. */
function describe(status: ProcessingStatus | null | undefined) {
  if (!status) return "–";
  const { state, jobs_done, jobs, problem } = status;
  switch (state) {
    case "not_started":
      return "Not started";
    case "running":
      return jobs === null
        ? "Looking at the file"
        : `Being prepared: ${formatNumber(jobs_done)} of ${formatNumber(jobs)}`;
    case "done":
      return "Ready";
    case "failed":
      return `A step failed: ${problem}`;
    case "refused":
      return `Cannot be processed: ${problem}`;
  }
}
