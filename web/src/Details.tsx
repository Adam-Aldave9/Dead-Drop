import { type RefObject, useEffect, useState } from "react";

import type { VideoDetails } from "./api";
import { Facts } from "./Facts";
import { formatNumber, formatSize, formatTime } from "./format";
import type { Playback } from "./usePlayback";

const PERIOD = 1_000;

type Props = { video: VideoDetails; playback: Playback };

export function Details({ video: { size, media_type, processing }, playback }: Props) {
  const { player, stalls, segment } = playback;
  const { ahead, dropped } = usePlayer(player);
  const qualities = processing?.newest_version?.qualities;
  return (
    <>
      <Facts
        facts={{
          Size: formatSize(size),
          Type: media_type,
          Qualities: qualities?.map((quality) => `${quality}p`).join(", "),
        }}
      />
      <h2>Your playback</h2>
      <Facts
        facts={{
          "Last segment from": segment && nameSource(segment.node),
          Quality: segment ? `${segment.quality}p` : "As it was uploaded",
          "Loaded ahead": ahead === undefined ? undefined : formatTime(Math.round(ahead) * 1_000),
          Stalls: formatNumber(stalls),
          "Dropped frames": dropped === undefined ? undefined : formatNumber(dropped),
        }}
      />
    </>
  );
}

function nameSource(node: string | undefined) {
  return node === undefined ? "This browser's cache" : `Node ${node}`;
}

/** Looks once a second, because a player does not say when these change. */
function usePlayer(player: RefObject<HTMLVideoElement | null>) {
  const [seen, setSeen] = useState(() => look(player.current));

  useEffect(() => {
    const timer = window.setInterval(() => setSeen(look(player.current)), PERIOD);
    return () => window.clearInterval(timer);
  }, [player]);

  return seen;
}

function look(player: HTMLVideoElement | null) {
  if (!player) return {};
  const { buffered, currentTime } = player;
  const ends = Array.from({ length: buffered.length }, (_, range) => ({
    start: buffered.start(range),
    end: buffered.end(range),
  }));
  const here = ends.find(({ start, end }) => start <= currentTime && currentTime <= end);
  return {
    ahead: here ? here.end - currentTime : 0,
    dropped: player.getVideoPlaybackQuality().droppedVideoFrames,
  };
}
