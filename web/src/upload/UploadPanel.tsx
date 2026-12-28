import { useEffect, useState, useSyncExternalStore } from "react";

import { formatSize, formatTimeLeft } from "../format";
import { DropField } from "./DropField";
import type { Progress, Upload } from "./Upload";

/** The limit of the server, in bytes. */
const LONGEST_TITLE = 1_024;

type Props = {
  upload: Upload;
  onChoose: (files: File[]) => void;
  /** Called after the upload was cancelled or has failed for good. */
  onClose: () => void;
};

export function UploadPanel({ upload, onChoose, onClose }: Props) {
  const progress = useSyncExternalStore(upload.subscribe, upload.snapshot);
  const [title, setTitle] = useState(upload.record.title);
  const [hasRequested, setHasRequested] = useState(upload.hasRequestedLink());
  const { phase } = progress;
  const { file } = upload.record;
  const isBusy = phase.name === "sending" || phase.name === "saving";

  useEffect(() => {
    if (!isBusy) return;
    const warn = (event: BeforeUnloadEvent) => event.preventDefault();
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [isBusy]);

  if (phase.name === "refused") {
    return (
      <div className="message" role="alert">
        <p>{phase.reason}</p>
        <button type="button" onClick={onClose}>
          Choose another video
        </button>
      </div>
    );
  }
  const titleProblem = checkTitle(title);
  return (
    <form
      className="upload"
      onSubmit={(event) => {
        event.preventDefault();
        setHasRequested(true);
        upload.requestLink();
      }}
    >
      <label>
        Title
        <input
          type="text"
          value={title}
          disabled={hasRequested}
          aria-invalid={titleProblem !== undefined}
          onChange={({ target }) => {
            setTitle(target.value);
            upload.rename(target.value);
          }}
        />
      </label>
      {titleProblem && <p role="alert">{titleProblem}</p>}
      <label>
        <span role="status">{describe(progress, hasRequested)}</span>
        <progress value={progress.bytes} max={file.size} />
      </label>
      <p className="quiet">
        {formatSize(progress.bytes)} of {formatSize(file.size)}
        {phase.name === "sending" && describeSpeed(progress, file.size)}
      </p>
      {phase.name === "sending" && progress.isTooSlow && (
        <p role="alert">
          This connection is too slow. Reel needs about 70 kilobytes per second to receive a video.
        </p>
      )}
      {phase.name === "needs_file" && (
        <DropField
          label={`Choose ${file.name} again`}
          hint="A browser cannot open a file again by itself. Only what is missing is sent."
          onChoose={onChoose}
        />
      )}
      <p className="actions">
        {phase.name === "paused" && (
          <button type="button" onClick={() => upload.resume()}>
            Go on
          </button>
        )}
        <button type="submit" disabled={hasRequested || titleProblem !== undefined}>
          Get link
        </button>
        <button
          type="button"
          disabled={phase.name === "saving"}
          onClick={() => {
            upload.cancel();
            onClose();
          }}
        >
          Cancel
        </button>
      </p>
    </form>
  );
}

function checkTitle(title: string) {
  const size = new TextEncoder().encode(title).length;
  if (size === 0) return "The video needs a title.";
  return size > LONGEST_TITLE ? "This title is too long." : undefined;
}

function describe({ phase, trouble }: Progress, hasRequested: boolean) {
  switch (phase.name) {
    case "sending":
      if (trouble) return `${trouble} Trying again…`;
      return hasRequested
        ? "The page of the video opens as soon as everything is sent."
        : "Sending. You can already type a title.";
    case "sent":
      return "Everything is sent. Press “Get link” to save the video.";
    case "saving":
      return trouble ? `${trouble} Trying again…` : "Saving…";
    case "saved":
      return "Saved.";
    case "paused":
      return `${phase.reason} The upload is paused, and nothing is lost.`;
    case "needs_file":
      return phase.reason ?? "This upload was interrupted.";
    case "refused":
      return phase.reason;
  }
}

function describeSpeed({ bytes, speed }: Progress, size: number) {
  if (!speed) return "";
  return ` · ${formatSize(speed)} per second · ${formatTimeLeft((size - bytes) / speed)}`;
}
