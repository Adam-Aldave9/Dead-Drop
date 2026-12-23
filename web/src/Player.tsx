import { useState } from "react";

import { originalUrl, showVideo, type Video } from "./api";
import { Problem } from "./Problem";

export function Player({ video }: { video: Video }) {
  const [problem, setProblem] = useState<string>();
  const [hasPicture, setHasPicture] = useState(true);

  async function explain(error: MediaError | null) {
    // The browser reports a missing server and an unknown format in the same way.
    const answer = await showVideo(video.id);
    if (!answer.ok) {
      setProblem(answer.reason);
    } else if (error?.code === MediaError.MEDIA_ERR_NETWORK) {
      setProblem("The server stopped sending this video.");
    } else {
      setProblem("This browser cannot play the format of this video.");
    }
  }

  return (
    <section>
      {problem ? (
        <Problem reason={problem} onRetry={() => setProblem(undefined)} />
      ) : (
        <video
          src={originalUrl(video.id)}
          controls
          onLoadedMetadata={(event) =>
            setHasPicture(event.currentTarget.videoWidth > 0)
          }
          onError={(event) => void explain(event.currentTarget.error)}
        />
      )}
      {!hasPicture && (
        <p className="message">This browser can play only the sound of this video.</p>
      )}
      <h2>{video.title}</h2>
    </section>
  );
}
