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

const moments = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "numeric",
  minute: "2-digit",
  second: "2-digit",
});

export function formatDate(millis: number) {
  return dates.format(millis);
}

/** To the second, for what happened lately. */
export function formatMoment(millis: number) {
  return moments.format(millis);
}

/** As the player shows it, such as 1:05 or 1:00:05. */
export function formatPosition(seconds: number) {
  const twoDigits = (number: number) => String(number).padStart(2, "0");
  const hours = Math.floor(seconds / 3_600);
  const minutes = Math.floor(seconds / 60) % 60;
  const start = hours > 0 ? `${hours}:${twoDigits(minutes)}` : minutes;
  return `${start}:${twoDigits(seconds % 60)}`;
}

export function formatNumber(number: number) {
  return numbers.format(number);
}

/** Enough of an ID to tell videos or workers apart. */
export function formatId(id: string) {
  return id.slice(0, 8);
}

export function formatViews(views: number) {
  return views === 1 ? "1 view" : `${formatNumber(views)} views`;
}

export function formatVideos(videos: number) {
  return videos === 1 ? "1 video" : `${formatNumber(videos)} videos`;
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

/** Hours alone, because these are sums over many people. */
export function formatHours(seconds: number) {
  const hours = seconds / 3_600;
  return new Intl.NumberFormat(undefined, {
    style: "unit",
    unit: "hour",
    unitDisplay: "long",
    maximumFractionDigits: hours < 10 ? 1 : 0,
  }).format(hours);
}

/** Only roughly, because nobody knows it better. */
export function formatTimeLeft(seconds: number) {
  if (seconds < 60) return "less than a minute left";
  const minutes = Math.round(seconds / 60);
  return minutes < 60
    ? `about ${formatTime(minutes * 60_000)} left`
    : `about ${formatTime(Math.round(seconds / 360) * 360_000)} left`;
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
