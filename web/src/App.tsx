import { useEffect, useState, useSyncExternalStore } from "react";

import { type Answer, listVideos, type Video } from "./api";
import { Cluster } from "./Cluster";
import { Library } from "./Library";
import { Player } from "./Player";
import { Problem } from "./Problem";

export function App() {
  const [list, setList] = useState<Answer<{ videos: Video[] }>>();
  const [buffer, setBuffer] = useState<number>();
  const selectedId = useSyncExternalStore(onHashChange, idInUrl);

  async function load() {
    setList(undefined);
    setList(await listVideos());
  }
  useEffect(() => void load(), []);

  return (
    <>
      <h1>Reel</h1>
      <main>{content()}</main>
      <Cluster buffer={buffer} library={list && (list.ok ? list.body.videos : [])} />
    </>
  );

  function content() {
    if (!list) {
      return <p className="message">Loading…</p>;
    }
    if (!list.ok) {
      return <Problem reason={list.reason} onRetry={() => void load()} />;
    }
    const { videos } = list.body;
    const selected = videos.find((video) => video.id === selectedId);
    return (
      <>
        {selected && <Player key={selected.id} video={selected} onBuffer={setBuffer} />}
        {!selected && selectedId && (
          <p className="message">The video in this address is not in the library.</p>
        )}
        <Library videos={videos} selectedId={selectedId} />
      </>
    );
  }
}

function onHashChange(notify: () => void) {
  window.addEventListener("hashchange", notify);
  return () => window.removeEventListener("hashchange", notify);
}

function idInUrl() {
  return window.location.hash.slice(1);
}
