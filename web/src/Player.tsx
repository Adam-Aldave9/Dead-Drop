import { useRef, useState } from "react";

import type { Version, VideoDetails } from "./api";
import { HlsVideo } from "./HlsVideo";
import { Original, type OriginalProblem } from "./Original";
import type { Position } from "./position";
import { Preparation } from "./Preparation";
import { Problem } from "./Problem";
import { isBeingPrepared } from "./processing";
import type { Playback } from "./usePlayback";

type Props = {
  video: VideoDetails;
  playback: Playback;
  /** Called when the server seems to be gone. */
  onTrouble: () => void;
};

export function Player({ video: { id, processing }, playback, onTrouble }: Props) {
  const newest = processing?.newest_version ?? undefined;
  const [playing, setPlaying] = useState<Version | "original">(newest ?? "original");
  const [problem, setProblem] = useState<OriginalProblem>();
  const position = useRef<Position>({ at: 0, wasPlaying: false });

  if (playing === "original" && problem && newest) {
    setPlaying(newest);
  }
  const isWatchable = playing !== "original" || !problem;
  // Nothing is wrong with a file that is only not ready for this browser yet.
  const isExpected =
    problem?.isFormat && (isBeingPrepared(processing) || processing?.state === "refused");

  function giveUp(problem: OriginalProblem) {
    setProblem(problem);
    onTrouble();
  }

  return (
    <>
      {playing === "original" ? (
        <Original
          id={id}
          position={position}
          playback={playback}
          hasProblem={!!problem}
          onProblem={giveUp}
        />
      ) : (
        <HlsVideo
          id={id}
          version={playing.number}
          position={position}
          playback={playback}
          onTrouble={onTrouble}
        />
      )}
      {playing === "original" && problem && !isExpected && (
        <Problem reason={problem.reason} onRetry={() => setProblem(undefined)} />
      )}
      {newest && isNewer(newest, playing) && (
        <p className="notice" role="status">
          {whatIsNew(newest, playing)}
          <button type="button" onClick={() => setPlaying(newest)}>
            Switch
          </button>
        </p>
      )}
      <Preparation status={processing} isWatchable={isWatchable} />
    </>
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
