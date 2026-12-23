const SIZE_UNITS = ["byte", "kilobyte", "megabyte", "gigabyte"] as const;

const dates = new Intl.DateTimeFormat(undefined, {
  dateStyle: "medium",
  timeStyle: "short",
});

export function formatDate(millis: number) {
  return dates.format(millis);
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
