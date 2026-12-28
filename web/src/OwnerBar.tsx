import { useCallback, useState } from "react";

import { deleteVideo, startProcessing, type VideoDetails } from "./api";
import { CopyLink, LinkField } from "./CopyLink";
import { DeleteButton } from "./DeleteButton";
import { linkTo, manageLinkTo } from "./owned";

type Props = {
  video: VideoDetails;
  ownerKey: string;
  /** Whether this browser could save the key. */
  isKept: boolean;
  onDeleted: () => void;
  onRetry: () => void;
};

/** What only the uploader of a video sees. */
export function OwnerBar({ video, ownerKey, isKept, onDeleted, onRetry }: Props) {
  const { id, title, processing } = video;
  const [problem, setProblem] = useState<string>();
  const remove = useCallback(() => deleteVideo(id, ownerKey), [id, ownerKey]);
  const manageLink = manageLinkTo(id, ownerKey);

  async function repeat() {
    const answer = await startProcessing(id, ownerKey);
    setProblem(answer.ok ? undefined : answer.reason);
    onRetry();
  }

  return (
    <aside className="owner" aria-label="Your video">
      <p>Anyone with this link can watch. Nobody can find the video without it.</p>
      {isKept ? (
        <p className="quiet">
          Browsers forget. Keep the manage link too: it lets you delete the video from anywhere.
        </p>
      ) : (
        <p role="alert">
          This browser cannot remember that the video is yours. Keep this manage link, because only
          with it can you delete the video later:
          <LinkField label="Manage link" link={manageLink} />
        </p>
      )}
      <p className="actions">
        <CopyLink label="Copy link" link={linkTo(id)} />
        <CopyLink label="Copy manage link" link={manageLink} />
        {processing?.state === "failed" && (
          <button type="button" onClick={() => void repeat()}>
            Try again
          </button>
        )}
        <DeleteButton title={title} remove={remove} onDeleted={onDeleted} />
      </p>
      {problem && <p role="alert">{problem}</p>}
    </aside>
  );
}
