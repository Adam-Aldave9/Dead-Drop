import { useCallback, useEffect, useState } from "react";

import { Tabs } from "../Tabs";
import { usePolling } from "../usePolling";
import "./admin.css";
import { listVideos, showCluster, showTimeline } from "./api";
import { Cluster } from "./Cluster";
import { findFaults, isAnalyticsAway } from "./faults";
import { Summary } from "./Summary";
import { useView } from "./useView";
import { Videos } from "./Videos";

const PERIOD = 5_000;
const PERIOD_OF_CLUSTER = 1_000;

export function AdminPage() {
  const cluster = usePolling(showCluster, PERIOD_OF_CLUSTER);
  const list = usePolling(listVideos, PERIOD);
  const timeline = usePolling(showTimeline, PERIOD);
  const [failures, setFailures] = useState<ReadonlyMap<string, boolean>>(new Map());
  const { view, open, panel } = useView();

  const videos = list.last?.videos;
  const failedVideos = videos?.filter(({ id }) => failures.get(id)).length ?? 0;
  const faults = findFaults({ cluster, list, events: timeline });

  useEffect(() => {
    document.title = "Dead Drop admin";
  }, []);

  const noteFailure = useCallback((id: string, hasFailed: boolean) => {
    setFailures((before) =>
      before.get(id) === hasFailed ? before : new Map(before).set(id, hasFailed),
    );
  }, []);

  return (
    <main className="admin">
      <h1>Dead Drop admin</h1>
      <Summary cluster={cluster} faults={faults} failedVideos={failedVideos} />
      <Tabs
        ref={panel}
        label="Details"
        open={view === "cluster" ? "Cluster" : "Videos"}
        onOpen={(name) => open(name === "Cluster" ? "cluster" : "videos")}
        tabs={[
          {
            name: "Videos",
            content: (
              <Videos
                videos={videos}
                problem={list.problem}
                areOutdated={list.isFailing}
                areCountsOutdated={isAnalyticsAway(timeline)}
                failures={failures}
                onFailed={noteFailure}
                onlyFailed={view === "failed"}
              />
            ),
          },
          {
            name: "Cluster",
            content: (
              <Cluster
                cluster={cluster}
                timeline={timeline}
                library={videos ?? (list.problem ? [] : undefined)}
              />
            ),
          },
        ]}
      />
    </main>
  );
}
