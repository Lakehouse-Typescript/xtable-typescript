const units: Readonly<Record<string, number>> = {
  millisecond: 1,
  second: 1000,
  minute: 60_000,
  hour: 3_600_000,
  day: 86_400_000,
  week: 604_800_000,
};

/** Reads a Delta duration such as `interval 1 week` as milliseconds. */
export function parseInterval(text: string | undefined): number | undefined {
  const parts = [
    ...(text ?? '')
      .trim()
      .toLowerCase()
      .replace(/^interval\s+/, '')
      .matchAll(/(\S+)\s+([a-z]+?)s?(?=\s|$)/g),
  ];
  const total = parts.reduce((sum, [, amount, unit = '']) => sum + Number(amount) * (units[unit] ?? NaN), 0);
  return parts.length > 0 && Number.isFinite(total) && total >= 0 ? total : undefined;
}
