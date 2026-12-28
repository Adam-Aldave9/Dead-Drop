import { randomHex } from "../random";
import { loadAll, remove, save } from "../storage";

const PREFIX = "reel.upload.";

/** All that is needed to go on after the page was closed. */
export type UploadRecord = {
  /** Only this browser knows it. */
  id: string;
  /** That of the server. Missing until it has opened an upload, which expires after 12 hours. */
  upload?: string;
  openRequest: string;
  commitRequest: string;
  /** Whether a commit was sent, whose answer can be lost. */
  isCommitting: boolean;
  key: string;
  title: string;
  mediaType: string;
  file: { name: string; size: number; modified: number };
  /** 0 until the server has said it. */
  partSize: number;
  /** `null` for a part that is not in yet. */
  hashes: (string | null)[];
};

export function newRecord(file: File, mediaType: string): UploadRecord {
  return {
    id: randomHex(),
    openRequest: randomHex(),
    commitRequest: randomHex(),
    isCommitting: false,
    key: randomHex(),
    title: file.name.replace(/(?<=.)\.[^.]*$/, ""),
    mediaType,
    file: { name: file.name, size: file.size, modified: file.lastModified },
    partSize: 0,
    hashes: [],
  };
}

/** A browser cannot open a file again by itself, so the user has to choose the same one. */
export function isSameFile({ file }: UploadRecord, { name, size, lastModified }: File) {
  return file.name === name && file.size === size && file.modified === lastModified;
}

export function isAllIn({ hashes }: UploadRecord) {
  return hashes.length > 0 && !hashes.includes(null);
}

export function listRecords() {
  return loadAll<UploadRecord>(PREFIX);
}

export function saveRecord(record: UploadRecord) {
  save(PREFIX + record.id, record);
}

export function removeRecord({ id }: UploadRecord) {
  remove(PREFIX + id);
}
