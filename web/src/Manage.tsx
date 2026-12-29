import { deleteVideo, type VideoDetails } from "./api";
import { CopyLink } from "./CopyLink";
import { DeleteButton } from "./DeleteButton";
import { manageLinkTo } from "./owned";

type Props = {
  video: VideoDetails;
  ownerKey: string;
  onDeleted: () => void;
};

/** What only the uploader of a video can do. */
export function Manage({ video: { id, title }, ownerKey, onDeleted }: Props) {
  return (
    <div className="manage">
      <section>
        <div>
          <h2>Manage link</h2>
          <p className="quiet">
            With it you can delete the video from any browser, and so can anyone else who has it.
            Keep it, because this browser may forget that the video is yours.
          </p>
        </div>
        <CopyLink label="Copy manage link" link={manageLinkTo(id, ownerKey)} />
      </section>
      <section>
        <div>
          <h2>Delete this video</h2>
          <p className="quiet">Its link stops working for everyone. This cannot be undone.</p>
        </div>
        <DeleteButton
          title={title}
          remove={() => deleteVideo(id, ownerKey)}
          onDeleted={onDeleted}
        />
      </section>
    </div>
  );
}
