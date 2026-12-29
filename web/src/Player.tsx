import { type ReactNode, useRef, useState } from "react";

import type { Version, VideoDetails } from "./api";
import { HlsVideo } from "./HlsVideo";
import { Original } from "./Original";
import { PlayerBox } from "./PlayerBox";
import type { Position } from "./position";
import { Preparation } from "./Preparation";
import { type PlaybackProblem, Problem } from "./Problem";
import { isBeingPrepared } from "./processing";
import { type Choice, listQualities, nameQuality } from "./qualities";
import { QualityMenu } from "./QualityMenu";
import type { Playback } from "./usePlayback";

const UNPLAYABLE = "This browser cannot play the original.";

type Props = {
  video: VideoDetails;
  playback: Playback;
  /** The button to prepare the video again, if this person may do that. */
  retry: ReactNode;
  /** Called when the server seems to be gone. */
  onTrouble: () => void;
};

/** The version is the newest one at the time of the choice. The stream plays that one. */
type Playing =
  | { choice: Exclude<Choice, "original">; version: Version }
  | { choice: "original"; version: Version | undefined };

export function Player({ video, playback, retry, onTrouble }: Props) {
  const { id, size, processing } = video;
  // The gateway sometimes cannot find out. What was ready before still is.
  const [status, setStatus] = useState(processing);
  if (processing && processing !== status) {
    setStatus(processing);
  }
  const newest = status?.newest_version ?? undefined;
  const [playing, setPlaying] = useState<Playing>(() => start(newest));
  const [problem, setProblem] = useState<PlaybackProblem>();
  const [isOriginalPlayable, setIsOriginalPlayable] = useState(true);
  /** Why the page has changed the quality by itself. */
  const [note, setNote] = useState<string>();
  const position = useRef<Position>({ at: 0, wasPlaying: false });

  if (playing.choice === "original" && problem && newest) {
    play(start(newest));
  }
  const isWatchable = playing.choice !== "original" || !problem;
  // Nothing is wrong with a file that is only not ready for this browser yet.
  const isExpected =
    !!problem?.isFormat && (isBeingPrepared(processing) || processing?.state === "refused");
  const entries = listQualities(status, size, isOriginalPlayable);

  function play(next: Playing, reason?: string) {
    setPlaying(next);
    setProblem(undefined);
    setNote(reason && `${reason} The quality is back on Auto.`);
  }

  function choose(choice: Choice) {
    if (choice === "original") {
      play({ choice, version: newest });
    } else if (newest) {
      play({ choice, version: newest });
    }
  }

  function giveUp(problem: PlaybackProblem) {
    const isOriginal = playing.choice === "original";
    if (isOriginal && problem.isFormat) {
      setIsOriginalPlayable(false);
    }
    if (isOriginal && newest) {
      play(start(newest), problem.isFormat ? UNPLAYABLE : problem.reason);
    } else {
      setProblem(problem);
    }
    onTrouble();
  }

  /** Until there is a stream, the sound alone is better than nothing. */
  function giveUpSoundAlone() {
    setIsOriginalPlayable(false);
    if (newest) play(start(newest), UNPLAYABLE);
  }

  function giveUpQuality() {
    if (playing.choice === "original") return;
    play(
      { choice: "auto", version: playing.version },
      `${nameQuality(playing.choice)} did not load in time.`,
    );
  }

  return (
    <>
      <PlayerBox
        playback={playback}
        position={position}
        isHidden={isExpected}
        hasControls={!problem}
        quality={
          entries.length > 1 && (
            <QualityMenu
              entries={entries}
              choice={playing.choice}
              shown={playback.shownQuality}
              onChoose={choose}
            />
          )
        }
      >
        {playing.choice === "original" ? (
          <Original
            id={id}
            position={position}
            playback={playback}
            hasProblem={!!problem}
            onProblem={giveUp}
            onNoPicture={giveUpSoundAlone}
          />
        ) : (
          <HlsVideo
            id={id}
            version={playing.version.number}
            quality={playing.choice}
            position={position}
            playback={playback}
            hasProblem={!!problem}
            onProblem={giveUp}
            onQualityFailed={giveUpQuality}
            onTrouble={onTrouble}
          />
        )}
        {note && (
          <p className="note brief" role="status">
            {note}
          </p>
        )}
        {problem && <Problem reason={problem.reason} onRetry={() => setProblem(undefined)} />}
      </PlayerBox>
      {newest && isNewer(newest, playing.version) && (
        <p className="notice" role="status">
          {whatIsNew(newest, playing.version)}
          <button
            type="button"
            onClick={() => choose(playing.choice === "original" ? "auto" : playing.choice)}
          >
            Switch
          </button>
        </p>
      )}
      <Preparation status={processing} isWatchable={isWatchable} retry={retry} />
    </>
  );
}

function start(newest: Version | undefined): Playing {
  return newest
    ? { choice: "auto", version: newest }
    : { choice: "original", version: undefined };
}

function isNewer(newest: Version, known: Version | undefined) {
  return !known || newest.number > known.number;
}

function whatIsNew({ qualities, has_sound }: Version, known: Version | undefined) {
  if (!known) {
    return `This video can now be streamed in ${names(qualities)}.`;
  }
  const added = qualities.filter((quality) => !known.qualities.includes(quality));
  const news = [
    ...(added.length > 0 ? [`in ${names(added)}`] : []),
    ...(has_sound && !known.has_sound ? ["with its sound"] : []),
  ];
  return `This video is now available ${news.join(" and ")}.`;
}

function names(qualities: number[]) {
  return qualities.map(nameQuality).join(" and ");
}
