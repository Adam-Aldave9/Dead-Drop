import type { ProcessingStatus } from "./api";
import { formatSize } from "./format";
import { isBeingPrepared } from "./processing";

/** A number is that of the pixels on the short side. */
export type Choice = "auto" | "original" | number;

export type Entry = {
  choice: Choice;
  /** Says how heavy it is, or why it cannot be chosen. */
  hint?: string;
  isReady: boolean;
};

export function listQualities(
  status: ProcessingStatus | null,
  originalSize: number,
  isOriginalPlayable: boolean,
): Entry[] {
  const newest = status?.newest_version;
  const ready = newest?.qualities ?? [];
  const planned = new Set([...(status?.planned_qualities ?? []), ...ready]);
  const missing = isBeingPrepared(status) ? "Being prepared" : "Could not be made";
  return [
    {
      choice: "original",
      hint: isOriginalPlayable ? formatSize(originalSize) : "This browser cannot play it",
      isReady: isOriginalPlayable,
    },
    ...[...planned]
      .sort((one, other) => other - one)
      .map((choice) => {
        const isReady = ready.includes(choice);
        return { choice, isReady, hint: isReady ? undefined : missing };
      }),
    ...(newest ? [{ choice: "auto" as const, isReady: true }] : []),
  ];
}

export function nameQuality(choice: Choice) {
  switch (choice) {
    case "auto":
      return "Auto";
    case "original":
      return "Original";
    default:
      return `${choice}p`;
  }
}
