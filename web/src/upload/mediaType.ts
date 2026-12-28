/** The same endings as in `crates/video-cli/src/put.rs`. */
const BY_ENDING: Record<string, string> = {
  avi: "video/x-msvideo",
  m4v: "video/x-m4v",
  mkv: "video/x-matroska",
  mov: "video/quicktime",
  mp4: "video/mp4",
  mpeg: "video/mpeg",
  mpg: "video/mpeg",
  ogv: "video/ogg",
  ts: "video/mp2t",
  webm: "video/webm",
};

/** `undefined` if it is no video. */
export function mediaTypeOf({ name, type }: File) {
  const known = type || BY_ENDING[name.split(".").at(-1)?.toLowerCase() ?? ""];
  return known?.startsWith("video/") ? known : undefined;
}
