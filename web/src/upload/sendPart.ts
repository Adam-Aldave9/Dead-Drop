import type { Answer } from "../api";

export type Sending = {
  /** Never fails. */
  answer: Promise<Answer<{ hash: string }>>;
  abort: () => void;
};

/** `fetch` does not say how far it is while it sends. */
export function sendPart(
  upload: string,
  part: number,
  data: ArrayBuffer,
  onProgress: (bytes: number) => void,
): Sending {
  const request = new XMLHttpRequest();
  const answer = new Promise<Answer<{ hash: string }>>((resolve) => {
    const unreachable = () => resolve({ ok: false, reason: "The server cannot be reached." });
    request.upload.onprogress = ({ loaded }) => onProgress(loaded);
    request.onerror = unreachable;
    request.onabort = unreachable;
    request.onload = () => {
      const { status, response } = request;
      if (status === 200 && response?.hash) {
        resolve({ ok: true, body: response });
      } else if (response?.error) {
        const reason = `The server reported a problem: ${response.error}.`;
        resolve({ ok: false, reason, status });
      } else {
        unreachable();
      }
    };
  });
  request.open("PUT", `/v1/uploads/${upload}/parts/${part}`);
  request.responseType = "json";
  request.send(data);
  return { answer, abort: () => request.abort() };
}
