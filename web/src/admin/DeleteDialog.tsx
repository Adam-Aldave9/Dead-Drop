import { useEffect, useId, useRef } from "react";
import { createPortal } from "react-dom";

import type { Video } from "../api";
import { formatDate, formatSize, formatViews } from "../format";

const DELETE = "delete";

type Props = {
  video: Video;
  /** `undefined` if nobody can say. */
  views: number | undefined;
  onClose: (isConfirmed: boolean) => void;
};

/** Asks once more, and names the video, because the dialog may cover it. */
export function DeleteDialog({ video, views, onClose }: Props) {
  const { title, size, created_at } = video;
  const dialog = useRef<HTMLDialogElement>(null);
  const id = useId();

  useEffect(() => {
    // In development, React does this twice.
    if (!dialog.current?.open) dialog.current?.showModal();
  }, []);

  // In a row or a tab that gets hidden, it would vanish and still block the page.
  return createPortal(
    <dialog
      ref={dialog}
      className="dialog"
      aria-labelledby={`${id}-question`}
      aria-describedby={`${id}-details`}
      onClose={({ currentTarget }) => onClose(currentTarget.returnValue === DELETE)}
    >
      <form method="dialog">
        <h2 id={`${id}-question`}>Delete this video?</h2>
        <div id={`${id}-details`}>
          <p>
            <strong>{title}</strong>
          </p>
          <p className="quiet">
            {[
              formatSize(size),
              ...(views === undefined ? [] : [formatViews(views)]),
              `uploaded ${formatDate(created_at)}`,
            ].join(" · ")}
          </p>
          <p>Its link stops working for everyone. This cannot be undone.</p>
        </div>
        <p className="answers">
          {/* The browser gives the focus to the first button. */}
          <button type="submit" className="button" value="keep">
            Keep it
          </button>
          <button type="submit" className="button danger" value={DELETE}>
            Delete video
          </button>
        </p>
      </form>
    </dialog>,
    document.body,
  );
}
