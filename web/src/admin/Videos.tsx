import { useEffect, useState } from "react";

import type { Video } from "../api";
import { formatNumber, formatVideos } from "../format";
import { FleetingButton } from "./FleetingButton";
import { VideoRow } from "./VideoRow";

const PAGE = 50;
const ID = /[0-9a-f]{32}/;

type Props = {
  /** `undefined` while it loads. */
  videos: Video[] | undefined;
  /** Why the newest request for the list failed. */
  problem: string | undefined;
  areOutdated: boolean;
  /** Whether that is so for the views and stalls. */
  areCountsOutdated: boolean;
  /** Whether a video has failed. Without an entry, its row does not know it yet. */
  failures: ReadonlyMap<string, boolean>;
  onFailed: (id: string, hasFailed: boolean) => void;
  /** Leaves out all others. */
  onlyFailed: boolean;
};

export function Videos(props: Props) {
  const { videos, problem, areOutdated, areCountsOutdated, failures, onFailed, onlyFailed } = props;
  const [search, setSearch] = useState("");
  const [most, setMost] = useState(PAGE);
  const [deleted, setDeleted] = useState<ReadonlySet<string>>(new Set());
  const [news, setNews] = useState<string>();
  const isPicked = usePicked(failures, onlyFailed);

  const existing = videos?.filter(({ id }) => !deleted.has(id));
  const found = existing?.filter((video) => onlyFailed || matches(video, search)) ?? [];
  // Each row asks for its state, and on a node that is only a gateway each answer is a call to
  // another node.
  const listed = found.filter(({ id }, index) => index < most || (onlyFailed && isPicked(id)));
  const isHidden = ({ id }: Video) => onlyFailed && !isPicked(id);
  const shown = listed.filter((video) => !isHidden(video));
  const next = Math.min(PAGE, found.length - listed.length);

  return (
    <>
      <div className="toolbar">
        {onlyFailed ? (
          <a href="#videos">Show all videos</a>
        ) : (
          <label className="search">
            Find a title, an ID or a link
            <input
              type="search"
              value={search}
              onChange={(event) => {
                setSearch(event.target.value);
                setMost(PAGE);
                setNews(undefined);
              }}
            />
          </label>
        )}
        <p role="status" aria-atomic="false">
          {news && <span>{news} </span>}
          <span>{describeList()}</span>
        </p>
      </div>
      {listed.length > 0 && (
        // Hidden rows still ask for their state, so that a new failure shows up.
        <div className={areOutdated ? "table outdated" : "table"} hidden={shown.length === 0}>
          <table className="videos">
            <thead>
              <tr>
                <th>Title</th>
                <th>State</th>
                <th className="number">Views</th>
                <th className="number" title="For each hour watched">
                  Stalls per hour
                </th>
                <th className="number">Size</th>
                <th>Uploaded</th>
                <th aria-label="Delete" />
              </tr>
            </thead>
            <tbody>
              {listed.map((video) => (
                <VideoRow
                  key={video.id}
                  video={video}
                  isHidden={isHidden(video)}
                  areCountsOutdated={areCountsOutdated}
                  onFailed={onFailed}
                  onNews={setNews}
                  onDeleted={() => {
                    setDeleted((before) => new Set(before).add(video.id));
                    onFailed(video.id, false);
                  }}
                />
              ))}
            </tbody>
          </table>
        </div>
      )}
      {next > 0 && (
        <FleetingButton findHeir={findLastTitle} onClick={() => setMost(most + PAGE)}>
          {onlyFailed ? "Check" : "Show"} {formatNumber(next)} more
        </FleetingButton>
      )}
    </>
  );

  function describeList() {
    if (!existing) return problem ? `${problem} Trying again…` : "Loading…";
    if (onlyFailed) {
      if (shown.length > 0) return `${formatVideos(shown.length)} that failed`;
      const areChecked = listed.every(({ id }) => failures.has(id));
      return areChecked ? "No video in the list failed." : "Checking the videos…";
    }
    if (existing.length === 0) return "Nobody has uploaded a video yet.";
    return found.length === 0 ? "No video matches." : formatVideos(found.length);
  }
}

/** One that is tried again stays among the failed ones, so that its new state can be seen there. */
function usePicked(failures: ReadonlyMap<string, boolean>, onlyFailed: boolean) {
  const [picked, setPicked] = useState<ReadonlySet<string>>(new Set());
  useEffect(() => {
    const failed = [...failures.keys()].filter((id) => failures.get(id));
    setPicked((before) => new Set(onlyFailed ? [...before, ...failed] : failed));
  }, [failures, onlyFailed]);
  return (id: string) => picked.has(id) || failures.get(id) === true;
}

function matches({ id, title }: Video, search: string) {
  const wanted = search.trim();
  const wantedId = ID.exec(wanted)?.[0];
  return wantedId === id || title.toLowerCase().includes(wanted.toLowerCase());
}

/** The new videos follow it. */
function findLastTitle(button: HTMLElement) {
  const panel = button.closest<HTMLElement>('[role="tabpanel"]');
  const titles = panel?.querySelectorAll<HTMLElement>("tr:not([hidden]) .title a") ?? [];
  return [...titles].at(-1) ?? panel;
}
