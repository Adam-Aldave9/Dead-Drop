const SIZE_UNITS = ["byte", "kilobyte", "megabyte", "gigabyte"] as const;

const TIME_UNITS = [
  { unit: "hour", millis: 3_600_000 },
  { unit: "minute", millis: 60_000 },
  { unit: "second", millis: 1_000 },
] as const;

/** Nodes and workers call the leader once a second, so a shorter time says nothing. */
const JUST_NOW = 2_000;

const numbers = new Intl.NumberFormat();

const dates = new Intl.DateTimeFormat(undefined, {
  dateStyle: "medium",
  timeStyle: "short",
});

export function formatDate(millis: number) {
  return dates.format(millis);
}

export function formatNumber(number: number) {
  return numbers.format(number);
}

export function formatTime(millis: number, signDisplay: "auto" | "exceptZero" = "auto") {
  const size = Math.abs(millis);
  const { unit, millis: length } = TIME_UNITS.find(({ millis }) => size >= millis) ?? {
    unit: "millisecond",
    millis: 1,
  };
  return new Intl.NumberFormat(undefined, {
    style: "unit",
    unit,
    signDisplay,
    maximumFractionDigits: 1,
  }).format(millis / length);
}

export function formatAge(millis: number) {
  return millis < JUST_NOW ? "just now" : `${formatTime(millis)} ago`;
}

export function formatSize(bytes: number) {
  let size = bytes;
  let power = 0;
  while (size >= 1000 && power < SIZE_UNITS.length - 1) {
    size /= 1000;
    power += 1;
  }
  return new Intl.NumberFormat(undefined, {
    style: "unit",
    unit: SIZE_UNITS[power],
    maximumFractionDigits: 1,
  }).format(size);
}
