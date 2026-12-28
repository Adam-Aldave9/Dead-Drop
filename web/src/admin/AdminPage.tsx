import { useEffect } from "react";

import { usePolling } from "../usePolling";
import { listVideos } from "./api";
import { Cluster } from "./Cluster";
import { Videos } from "./Videos";

const PERIOD = 5_000;

export function AdminPage() {
  const { last, problem } = usePolling(listVideos, PERIOD);
  const videos = last?.videos;

  useEffect(() => {
    document.title = "Dead Drop admin";
  }, []);

  return (
    <main className="admin">
      <h1>Dead Drop admin</h1>
      <Cluster library={videos ?? (problem ? [] : undefined)} />
      <Videos videos={videos} problem={problem} />
    </main>
  );
}
