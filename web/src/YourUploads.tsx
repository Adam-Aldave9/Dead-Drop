import { useCallback, useEffect, useState } from "react";

import { deleteVideo, showVideo } from "./api";
import { CopyLink } from "./CopyLink";
import { DeleteButton } from "./DeleteButton";
import { formatNumber } from "./format";
import { forgetOwned, linkTo, listOwned, manageLinkTo, type Owned } from "./owned";
import { isSettled } from "./processing";
import { usePolling } from "./usePolling";

const PERIOD = 5_000;
/** Each row asks the server for its state. */
const PAGE = 20;

/** The videos whose keys this browser has. */
export function YourUploads() {
  const [videos, setVideos] = useState(listOwned);
  const [most, setMost] = useState(PAGE);
  const reload = useCallback(() => setVideos(listOwned()), []);

  // Another tab can save or delete a video too.
  useEffect(() => {
    window.addEventListener("storage", reload);
    return () => window.removeEventListener("storage", reload);
  }, [reload]);

  if (videos.length === 0) return null;
  return (
    <section className="uploads" aria-labelledby="uploads">
      <h2 id="uploads">Your uploads</h2>
      <p className="quiet">
        Only this browser knows that they are yours. A manage link lets you delete a video from
        anywhere, so keep it if you may need it.
      </p>
      <ul>
        {videos.slice(0, most).map((video) => (
          <Row key={video.id} video={video} onForget={reload} />
        ))}
      </ul>
      {videos.length > most && (
        <button type="button" onClick={() => setMost(most + PAGE)}>
          Show {formatNumber(Math.min(PAGE, videos.length - most))} more
        </button>
      )}
    </section>
  );
}

function Row({ video, onForget }: { video: Owned; onForget: () => void }) {
  const { id, key } = video;
  // Empty if the video was deleted before this browser got its manage link.
  const title = video.title || "A video";
  const ask = useCallback(() => showVideo(id), [id]);
  const { last, status } = usePolling(ask, PERIOD, isSettled);
  const [isLeaving, setIsLeaving] = useState(false);
  const isGone = status === 404;

  function forget() {
    forgetOwned(id);
    onForget();
  }

  return (
    <li>
      <strong className="title">{title}</strong>
      <span className="quiet">{isGone ? "This video was deleted" : describe(last?.processing?.state)}</span>
      {isGone ? (
        <span className="actions">
          <button type="button" aria-label={`Take ${title} off the list`} onClick={forget}>
            Take off the list
          </button>
        </span>
      ) : isLeaving ? (
        <span className="question" role="group" aria-label={`Take ${title} off the list`}>
          <span role="status">After this, only the manage link can delete the video.</span>
          <CopyLink label="Copy manage link" link={manageLinkTo(id, key)} />
          <button type="button" onClick={forget}>
            Take it off
          </button>
          <button type="button" autoFocus onClick={() => setIsLeaving(false)}>
            Keep it
          </button>
        </span>
      ) : (
        <span className="actions">
          <a href={`/f/${id}`} aria-label={`Open ${title}`}>
            Open
          </a>
          <CopyLink label="Copy link" link={linkTo(id)} title={title} />
          <DeleteButton title={title} remove={() => deleteVideo(id, key)} onDeleted={forget} />
          <button
            type="button"
            aria-label={`Take ${title} off the list`}
            onClick={() => setIsLeaving(true)}
          >
            Take off the list
          </button>
        </span>
      )}
    </li>
  );
}

function describe(state: string | undefined) {
  switch (state) {
    case "not_started":
    case "running":
      return "Being prepared";
    case "done":
      return "Ready";
    case "failed":
      return "Not every version could be made";
    case "refused":
      return "This file cannot be played";
    default:
      return "";
  }
}
