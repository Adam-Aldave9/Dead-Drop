import type { Video } from "../api";
import { formatNumber } from "../format";
import { usePolling } from "../usePolling";
import { showViewers } from "./api";
import { VideoTitle } from "./VideoTitle";

/** The server counts anew only every 10 seconds. */
const PERIOD = 5_000;

type Props = {
  /** As in `ClusterStatus`. */
  hotVideos: Record<string, number | null>;
  /** `undefined` while it loads. */
  library: Video[] | undefined;
  areOutdated: boolean;
};

export function HotVideos(props: Props) {
  const isEmpty = Object.keys(props.hotVideos).length === 0;
  return isEmpty ? <p>No video is hot.</p> : <Table {...props} />;
}

function Table({ hotVideos, library, areOutdated }: Props) {
  const { last, isFailing } = usePolling(showViewers, PERIOD);
  const viewers = isFailing ? undefined : last?.viewers;
  return (
    <>
      <div className={areOutdated ? "table outdated" : "table"}>
        <table>
          <thead>
            <tr>
              <th>Title</th>
              {viewers && <th className="number">Viewers</th>}
              <th className="number">Extra copies</th>
            </tr>
          </thead>
          <tbody>
            {Object.entries(hotVideos).map(([id, missing]) => (
              <tr key={id}>
                <th scope="row" title={id} className="title">
                  <VideoTitle id={id} library={library} />
                </th>
                {viewers && (
                  <td className="number" data-label="Viewers">
                    {describeViewers(viewers[id])}
                  </td>
                )}
                <td className="number" data-label="Extra copies">
                  {describeCopies(missing)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {isFailing && <p>Nobody can say right now how many are watching.</p>}
    </>
  );
}

/** A video that has just become hot can be missing in the last answer. */
function describeViewers(viewers: number | undefined) {
  return viewers === undefined ? "–" : formatNumber(viewers);
}

/** Not "five copies", because a small cluster has fewer. */
function describeCopies(missing: number | null) {
  if (missing === null) {
    return "Not counted yet";
  }
  return missing === 0 ? "All there" : `${formatNumber(missing)} missing`;
}
