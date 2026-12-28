import { useCallback, useState } from "react";

import {
  deleteVideo,
  type ProcessingStatus,
  showAnalytics,
  showVideo,
  startProcessing,
  type Video,
  type VideoAnalytics,
} from "../api";
import { DeleteButton } from "../DeleteButton";
import { formatDate, formatNumber, formatSize } from "../format";
import { isSettled } from "../processing";
import { usePolling } from "../usePolling";

const PAGE = 50;
const PERIOD = 5_000;
/** The server counts anew only every 10 seconds. */
const PERIOD_OF_COUNTS = 10_000;
const ID = /[0-9a-f]{32}/;

type Props = {
  /** `undefined` while it loads. */
  videos: Video[] | undefined;
  /** Why the list could not be read again. */
  problem: string | undefined;
};

export function Videos({ videos, problem }: Props) {
  const [search, setSearch] = useState("");
  const [most, setMost] = useState(PAGE);
  const [deleted, setDeleted] = useState<ReadonlySet<string>>(new Set());

  const found = videos?.filter((video) => !deleted.has(video.id) && matches(video, search));
  // Each row asks for its state, and on a node that is only a gateway each answer is a call to
  // another node.
  const shown = found?.slice(0, most) ?? [];

  return (
    <section aria-labelledby="videos">
      <h2 id="videos">Videos</h2>
      <p role="status">{summary()}</p>
      <label className="search">
        Find a title, an ID or a link
        <input
          type="search"
          value={search}
          onChange={(event) => {
            setSearch(event.target.value);
            setMost(PAGE);
          }}
        />
      </label>
      {shown.length > 0 && (
        <div className={problem ? "table outdated" : "table"}>
          <table>
            <thead>
              <tr>
                <th>Title</th>
                <th className="number">Size</th>
                <th className="number">Views</th>
                <th className="number" title="For each hour watched">
                  Stalls per hour
                </th>
                <th>Uploaded</th>
                <th>State</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {shown.map((video) => (
                <Row
                  key={video.id}
                  video={video}
                  onDeleted={() => setDeleted((before) => new Set(before).add(video.id))}
                />
              ))}
            </tbody>
          </table>
        </div>
      )}
      {found && found.length > shown.length && (
        <button type="button" onClick={() => setMost(most + PAGE)}>
          Show {formatNumber(Math.min(PAGE, found.length - shown.length))} more
        </button>
      )}
    </section>
  );

  function summary() {
    if (!videos || !found) return problem ?? "Loading…";
    if (problem) return `${problem} This is the last answer.`;
    if (videos.length === 0) return "Nobody has uploaded a video yet.";
    if (found.length === 0) return "No video matches.";
    return found.length === 1 ? "1 video" : `${formatNumber(found.length)} videos`;
  }
}

function matches({ id, title }: Video, search: string) {
  const wanted = search.trim();
  const wantedId = ID.exec(wanted)?.[0];
  return wantedId === id || title.toLowerCase().includes(wanted.toLowerCase());
}

function Row({ video, onDeleted }: { video: Video; onDeleted: () => void }) {
  const { id, title, size, created_at } = video;
  const ask = useCallback(() => showVideo(id), [id]);
  const { last, wake } = usePolling(ask, PERIOD, isSettled);
  const count = useCallback(() => showAnalytics(id), [id]);
  const { last: analytics } = usePolling(count, PERIOD_OF_COUNTS);
  const [problem, setProblem] = useState<string>();
  const remove = useCallback(() => deleteVideo(id), [id]);

  async function repeat() {
    const answer = await startProcessing(id);
    setProblem(answer.ok ? undefined : answer.reason);
    wake();
  }

  return (
    <tr>
      <th scope="row" className="title" title={`${title}\n${id}`}>
        {title}
      </th>
      <td className="number">{formatSize(size)}</td>
      <td className="number">{analytics ? formatNumber(analytics.views) : "–"}</td>
      <td className="number">{describeStalls(analytics)}</td>
      <td>{formatDate(created_at)}</td>
      <td className="state">{problem ?? describe(last?.processing)}</td>
      <td className="actions">
        <a href={`/f/${id}`} aria-label={`Open ${title}`}>
          Open
        </a>
        {last?.processing?.state === "failed" && (
          <button type="button" aria-label={`Try again: ${title}`} onClick={() => void repeat()}>
            Try again
          </button>
        )}
        <DeleteButton title={title} remove={remove} onDeleted={onDeleted} />
      </td>
    </tr>
  );
}

function describeStalls(analytics: VideoAnalytics | undefined) {
  if (!analytics || analytics.watched_seconds === 0) return "–";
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
