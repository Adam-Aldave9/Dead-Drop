import { useEffect, useState, useSyncExternalStore } from "react";

import { type Answer, showLimits } from "./api";
import { formatSize } from "./format";
import { manageLinkTo } from "./owned";
import { DropField } from "./upload/DropField";
import { mediaTypeOf } from "./upload/mediaType";
import {
  isAllIn,
  isSameFile,
  listRecords,
  newRecord,
  removeRecord,
  type UploadRecord,
} from "./upload/record";
import { Upload } from "./upload/Upload";
import { UploadPanel } from "./upload/UploadPanel";
import { usePolling } from "./usePolling";
import { YourUploads } from "./YourUploads";

const PERIOD = 5_000;

export function StartPage() {
  const { last: limits } = usePolling(showLimits, PERIOD, isAnswered);
  const largest = limits?.largest_file;
  const [upload, setUpload] = useState<Upload>();
  const [unfinished, setUnfinished] = useState(listRecords);
  const [problem, setProblem] = useState<string>();

  // Its answer was lost when the page was closed, and the video may exist already.
  useEffect(() => {
    const record = listRecords().find(({ isCommitting }) => isCommitting);
    if (!record) return;
    const started = new Upload(record);
    setUpload(started);
    started.start();
    return () => started.stop();
  }, []);

  function begin(record: UploadRecord, file?: File) {
    const started = new Upload(record, file);
    setUpload(started);
    setProblem(undefined);
    started.start();
  }

  function choose(files: File[]) {
    const [file] = files;
    if (!file) return;
    if (files.length > 1) {
      setProblem("Choose one video at a time.");
      return;
    }
    if (upload && isSameFile(upload.record, file)) {
      upload.resume(file);
      return;
    }
    const mediaType = mediaTypeOf(file);
    const reason = refuse(file, mediaType, largest);
    if (reason || !mediaType) {
      setProblem(reason);
      return;
    }
    upload?.cancel();
    begin(listRecords().find((record) => isSameFile(record, file)) ?? newRecord(file, mediaType), file);
  }

  function close() {
    setUpload(undefined);
    setUnfinished(listRecords());
  }

  return (
    <>
      <section>
        <h1>Share a video with a link</h1>
        {upload ? (
          <>
            <OpenWhenSaved upload={upload} />
            <UploadPanel
              key={upload.record.id}
              upload={upload}
              onChoose={choose}
              onClose={close}
            />
          </>
        ) : (
          <DropField
            label="Drop a video here, or click to choose one"
            hint={largest ? `At most ${formatSize(largest)}` : ""}
            onChoose={choose}
          />
        )}
        {problem && (
          <p className="notice" role="alert">
            {problem}
          </p>
        )}
        <p className="quiet">
          Anyone with the link can watch and download the video. Nobody can find it without the
          link.
        </p>
      </section>
      {!upload && (
        <Unfinished
          records={unfinished}
          onFinish={(record) => begin(record)}
          onDiscard={(record) => {
            removeRecord(record);
            setUnfinished(listRecords());
          }}
        />
      )}
      <YourUploads />
    </>
  );
}

function isAnswered(answer: Answer<unknown>) {
  return answer.ok;
}

function refuse({ name, size }: File, mediaType: string | undefined, largest = Infinity) {
  if (!mediaType) return `${name} is no video. Only videos can be uploaded.`;
  if (size === 0) return `${name} is empty.`;
  if (size > largest) {
    return `${name} has ${formatSize(size)}, but a video can have at most ${formatSize(largest)}.`;
  }
  return undefined;
}

function OpenWhenSaved({ upload }: { upload: Upload }) {
  const { phase } = useSyncExternalStore(upload.subscribe, upload.snapshot);

  useEffect(() => {
    if (phase.name !== "saved") return;
    const { id } = phase.video;
    // Without the key in the address, it would be lost here.
    const address = phase.isKeyKept ? `/f/${id}` : manageLinkTo(id, upload.record.key);
    window.location.assign(address);
    // The Back button can bring this page back as it was left.
    const listening = new AbortController();
    const reload = ({ persisted }: PageTransitionEvent) => {
      if (persisted) window.location.reload();
    };
    window.addEventListener("pageshow", reload, { signal: listening.signal });
    return () => listening.abort();
  }, [phase, upload]);

  return null;
}

type UnfinishedProps = {
  records: UploadRecord[];
  onFinish: (record: UploadRecord) => void;
  onDiscard: (record: UploadRecord) => void;
};

function Unfinished({ records, onFinish, onDiscard }: UnfinishedProps) {
  if (records.length === 0) return null;
  return (
    <section className="uploads" aria-labelledby="unfinished">
      <h2 id="unfinished">Not finished</h2>
      <ul>
        {records.map((record) => (
          <li key={record.id}>
            <strong className="title">{record.title || record.file.name}</strong>
            <span className="quiet">
              {isAllIn(record)
                ? "Everything is sent, but the video is not saved yet."
                : `Choose ${record.file.name} again to send the rest, unless another tab is sending it.`}
            </span>
            <span className="actions">
              {isAllIn(record) && (
                <button type="button" onClick={() => onFinish(record)}>
                  Go on
                </button>
              )}
              <button type="button" onClick={() => onDiscard(record)}>
                Discard
              </button>
            </span>
          </li>
        ))}
      </ul>
    </section>
  );
}
