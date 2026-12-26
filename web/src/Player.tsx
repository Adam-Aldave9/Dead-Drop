import { useCallback, useEffect, useRef, useState } from "react";

import { showVideo, type Version, type Video } from "./api";
import { HlsVideo } from "./HlsVideo";
import { Original } from "./Original";
import type { Position } from "./position";
import { Processing } from "./Processing";
import { Replays } from "./Replays";
import { usePolling } from "./usePolling";

const PERIOD = 2_000;

type Props = {
  video: Video;
  /** In whole seconds, or `undefined` once nobody can say. */
  onBuffer: (secondsAhead: number | undefined) => void;
};

export function Player({ video, onBuffer }: Props) {
  const ask = useCallback(() => showVideo(video.id), [video.id]);
  const { last, problem } = usePolling(ask, PERIOD);
  const [playing, setPlaying] = useState<Version | "original">();
  const [originalProblem, setOriginalProblem] = useState<string>();
  const position = useRef<Position>({ at: 0, wasPlaying: false });
  useEffect(() => () => onBuffer(undefined), [onBuffer]);

  const newest = last?.processing?.newest_version ?? undefined;
  if (last && !playing) {
    setPlaying(newest ?? "original");
  }
  if (playing === "original" && originalProblem && newest) {
    setPlaying(newest);
  }

  return (
    <section>
      {!playing && <p className="message">{problem ?? "Loading…"}</p>}
      {playing === "original" && (
        <Original
          id={video.id}
          position={position}
          problem={originalProblem}
          onProblem={setOriginalProblem}
        />
      )}
      {playing && playing !== "original" && (
        <HlsVideo
          id={video.id}
          version={playing.number}
          position={position}
          onBuffer={(secondsAhead) => onBuffer(Math.floor(secondsAhead))}
        />
      )}
      {newest && <Replays id={video.id} />}
      {playing && newest && isNewer(newest, playing) && (
        <p className="notice" role="status">
          {whatIsNew(newest, playing)}
          <button type="button" onClick={() => setPlaying(newest)}>
            Switch
          </button>
        </p>
      )}
      <h2>{video.title}</h2>
      {last?.processing && <Processing id={video.id} status={last.processing} />}
    </section>
  );
}

function isNewer(newest: Version, playing: Version | "original") {
  return playing === "original" || newest.number > playing.number;
}

function whatIsNew({ qualities, has_sound }: Version, playing: Version | "original") {
  if (playing === "original") {
    return `This video can now be streamed in ${names(qualities)}.`;
  }
  const added = qualities.filter((quality) => !playing.qualities.includes(quality));
  const news = [
    ...(added.length > 0 ? [`in ${names(added)}`] : []),
    ...(has_sound && !playing.has_sound ? ["with its sound"] : []),
  ];
  return `This video is now available ${news.join(" and ")}.`;
}

function names(qualities: number[]) {
  return qualities.map((quality) => `${quality}p`).join(" and ");
}
