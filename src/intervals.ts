import { XTableError } from './errors.js';

const day = 86_400_000;
const defaults = {
  'delta.deletedFileRetentionDuration': 7 * day,
  'delta.logRetentionDuration': 30 * day,
};

/** An explicit retention setting must be understood before cleanup can run. */
export function retentionMillis(
  configuration: Readonly<Record<string, string>>,
  property: keyof typeof defaults,
): number {
  const value = configuration[property];
  if (value === undefined) {
    return defaults[property];
  }
  const millis = parseInterval(value);
  if (millis === undefined) {
    throw new XTableError('INVALID_ARGUMENT', `Invalid retention interval for ${property}`);
  }
  return millis;
}

const unitMicros: Readonly<Record<string, bigint>> = {
  microsecond: 1n,
  millisecond: 1_000n,
  second: 1_000_000n,
  minute: 60_000_000n,
  hour: 3_600_000_000n,
  day: 86_400_000_000n,
  week: 604_800_000_000n,
};

/** Match Delta's whole-unit intervals and round the total up to the next millisecond. */
export function parseInterval(text: string | undefined): number | undefined {
  if (typeof text !== 'string') {
    return;
  }
  const parts = text
    .trim()
    .toLowerCase()
    .replace(/^interval\s+/, '')
    .split(/\s+/);
  let micros = 0n;
  for (let index = 0; index < parts.length; index += 2) {
    const amount = parts[index] ?? '';
    const unit = unitMicros[parts[index + 1]?.replace(/s$/, '') ?? ''];
    if (!/^\d{1,19}$/.test(amount) || typeof unit !== 'bigint') {
      return;
    }
    micros += BigInt(amount) * unit;
  }
  const millis = Number((micros + 999n) / 1_000n);
  return Number.isSafeInteger(millis) ? millis : undefined;
}
