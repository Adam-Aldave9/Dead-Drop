import { useEffect, useState } from "react";

import { showVideo, type Video } from "./api";
import { formatNumber } from "./format";

/** Enough of an ID to tell videos apart. */
const SHORT = 8;

type Props = {
  /** As in `ClusterStatus`. */
  hotVideos: Record<string, number | null>;
  /** `undefined` while it loads. */
  library: Video[] | undefined;
  areOutdated: boolean;
};

export function HotVideos({ hotVideos, library, areOutdated }: Props) {
  const videos = Object.entries(hotVideos);
  if (videos.length === 0) {
    return <p>No video is hot.</p>;
  }
  return (
    <div className={areOutdated ? "table outdated" : "table"}>
      <table>
        <thead>
          <tr>
            <th>Hot video</th>
            <th className="number">Extra copies</th>
          </tr>
        </thead>
        <tbody>
          {videos.map(([id, missing]) => (
            <tr key={id}>
              <th scope="row" title={id} className="title">
                <Title id={id} library={library} />
              </th>
              <td className="number">{describe(missing)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/** Not "five copies", because a small cluster has fewer. */
function describe(missing: number | null) {
  if (missing === null) {
    return "Not counted yet";
  }
  return missing === 0 ? "All there" : `${formatNumber(missing)} missing`;
}

/** The library is as old as the page, so a newer video is not in it. */
function Title({ id, library }: { id: string; library: Video[] | undefined }) {
  const [answer, setAnswer] = useState<string>();
  const known = library?.find((video) => video.id === id)?.title;
  const isNew = library !== undefined && known === undefined;

  useEffect(() => {
    if (isNew) {
      void showVideo(id).then((video) => video.ok && setAnswer(video.body.title));
    }
  }, [id, isNew]);

  return known ?? answer ?? id.slice(0, SHORT);
}
