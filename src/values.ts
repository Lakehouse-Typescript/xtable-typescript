import { XTableError } from './errors.js';

const microsPerSecond = 1_000_000n;
const microsPerDay = 86_400n * microsPerSecond;
const minLong = -(1n << 63n);
const maxLong = (1n << 63n) - 1n;
// Gregorian dates repeat every 400 years, including the leap-day pattern.
const daysPerCycle = 146_097;
const minInt = -0x8000_0000;
const maxInt = 0x7fff_ffff;

export interface DecimalType {
  readonly precision: number;
  readonly scale: number;
}

export function decimalType(type: string): DecimalType | undefined {
  const match = /^decimal\((\d+),\s*(-?\d+)\)$/.exec(type);
  return match ? { precision: Number(match[1]), scale: Number(match[2]) } : undefined;
}

/** Days since 1970-01-01, or undefined when the text is not a calendar date. */
export function parseDateDays(text: string): number | undefined {
  const match = /^([+-]?\d{4,7})-(\d{2})-(\d{2})$/.exec(text);
  if (!match) {
    return;
  }
  const [year, month, day] = [Number(match[1]), Number(match[2]), Number(match[3])];
  // A full signed day count exceeds the range of JavaScript Date.
  const cycles = Math.trunc(year / 400);
  const withinCycle = year - cycles * 400;
  const date = new Date(0);
  date.setUTCFullYear(withinCycle, month - 1, day);
  if (
    date.getUTCFullYear() !== withinCycle ||
    date.getUTCMonth() !== month - 1 ||
    date.getUTCDate() !== day
  ) {
    return;
  }
  const days = cycles * daysPerCycle + date.getTime() / 86_400_000;
  return days >= minInt && days <= maxInt ? days : undefined;
}

export interface ParsedTimestamp {
  readonly micros: bigint;
  /** Number of fractional second digits in the text. */
  readonly digits: number;
}

/** Microseconds since the epoch. Text without an offset is read as UTC. */
export function parseTimestampMicros(text: string): ParsedTimestamp | undefined {
  const match =
    /^([+-]?\d{4,7}-\d{2}-\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?\s*(Z|[+-]\d{2}:?\d{2})?$/i.exec(
      text,
    );
  const days = match?.[1] === undefined ? undefined : parseDateDays(match[1]);
  if (!match || days === undefined) {
    return;
  }
  const [hour, minute, second] = [Number(match[2] ?? 0), Number(match[3] ?? 0), Number(match[4] ?? 0)];
  const offset = offsetMinutes(match[6]);
  if (hour > 23 || minute > 59 || second > 59 || offset === undefined) {
    return;
  }
  const fraction = match[5] ?? '';
  const micros =
    BigInt(days) * microsPerDay +
    BigInt(hour * 3600 + minute * 60 + second - offset * 60) * microsPerSecond +
    BigInt(fraction.slice(0, 6).padEnd(6, '0'));
  return micros >= minLong && micros <= maxLong ? { micros, digits: fraction.length } : undefined;
}

/** Tells whether a time in the Delta log leaves its time zone to the reader. */
export function isLocalTime(text: string | null | undefined): boolean {
  return text !== null && text !== undefined && text !== '' && !/(?:Z|[+-]\d{2}:?\d{2})$/i.test(text);
}

function offsetMinutes(zone: string | undefined): number | undefined {
  if (zone === undefined || zone.toUpperCase() === 'Z') {
    return 0;
  }
  const remainder = Number(zone.slice(-2));
  const minutes = Number(zone.slice(1, 3)) * 60 + remainder;
  // Spark's java.time.ZoneOffset accepts offsets through ±18:00.
  if (remainder > 59 || minutes > 18 * 60) {
    return;
  }
  return zone.startsWith('-') ? -minutes : minutes;
}

export function formatDateDays(days: number): string {
  const cycles = Math.trunc(days / daysPerCycle);
  const date = new Date((days - cycles * daysPerCycle) * 86_400_000);
  const year = date.getUTCFullYear() + cycles * 400;
  let digits = String(Math.abs(year)).padStart(4, '0');
  if (year < 0 || year > 9999) {
    digits = (year < 0 ? '-' : '+') + digits;
  }
  return `${digits}-${pad(date.getUTCMonth() + 1)}-${pad(date.getUTCDate())}`;
}

/** ISO 8601 date and time with six fractional digits and no zone. */
export function formatTimestampMicros(micros: bigint, separator: ' ' | 'T' = 'T'): string {
  const days = floorDivide(micros, microsPerDay);
  const rest = micros - days * microsPerDay;
  const seconds = Number(rest / microsPerSecond);
  const time = [Math.floor(seconds / 3600), Math.floor(seconds / 60) % 60, seconds % 60].map(pad).join(':');
  return `${formatDateDays(Number(days))}${separator}${time}.${String(rest % microsPerSecond).padStart(6, '0')}`;
}

export function floorDivide(value: bigint, divisor: bigint): bigint {
  const quotient = value / divisor;
  return value % divisor < 0n ? quotient - 1n : quotient;
}

function pad(value: number): string {
  return String(value).padStart(2, '0');
}

/** Unscaled decimal value, or undefined when the text needs more scale or precision than allowed. */
export function parseDecimal(text: string, { precision, scale }: DecimalType): bigint | undefined {
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(text);
  if (!match || !(match[2] || match[3])) {
    return;
  }
  const fraction = match[3] ?? '';
  const shift = scale - fraction.length + Number(match[4] ?? 0);
  if (Math.abs(shift) > 100) {
    return;
  }
  let unscaled = BigInt((match[2] ?? '') + fraction || '0');
  if (shift >= 0) {
    unscaled *= 10n ** BigInt(shift);
  } else {
    const divisor = 10n ** BigInt(-shift);
    if (unscaled % divisor !== 0n) {
      return;
    }
    unscaled /= divisor;
  }
  if (unscaled >= 10n ** BigInt(precision)) {
    return;
  }
  return match[1] === '-' ? -unscaled : unscaled;
}

export function formatDecimal(unscaled: bigint, scale: number): string {
  const digits = String(unscaled < 0n ? -unscaled : unscaled).padStart(scale + 1, '0');
  const sign = unscaled < 0n ? '-' : '';
  return scale === 0 ? `${sign}${digits}` : `${sign}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

export function parseLong(text: string): bigint | undefined {
  if (!/^[+-]?\d+$/.test(text)) {
    return;
  }
  const value = BigInt(text);
  return value >= minLong && value <= maxLong ? value : undefined;
}

export function parseInteger(text: string): number | undefined {
  const value = parseLong(text);
  return value !== undefined && value >= minInt && value <= maxInt ? Number(value) : undefined;
}

export function parseFloating(text: string, single: boolean): number | undefined {
  if (!/^(?:NaN|[+-]?Infinity|[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)$/.test(text)) {
    return;
  }
  return single ? Math.fround(Number(text)) : Number(text);
}

/** Iceberg partition value for a value string from the Delta log. */
export function partitionValue(type: string, text: string | null | undefined, column: string): unknown {
  // The Delta protocol stores null partition values as null or an empty string.
  if (text === null || text === undefined || text === '') {
    return null;
  }
  const value = parsePartitionText(type, text);
  if (value === undefined) {
    throw new XTableError('CORRUPT_DATA', `Invalid ${type} partition value '${text}' for column ${column}`);
  }
  return value;
}

function parsePartitionText(type: string, text: string): unknown {
  switch (type) {
    case 'string':
      return text;
    case 'boolean': {
      const value = text.toLowerCase();
      return value === 'true' || value === 'false' ? value === 'true' : undefined;
    }
    case 'int':
      return parseInteger(text);
    case 'long':
      return parseLong(text);
    case 'float':
    case 'double':
      return parseFloating(text, type === 'float');
    case 'date':
      return parseDateDays(text);
    case 'timestamp':
    case 'timestamptz':
      return parseTimestampMicros(text)?.micros;
    default: {
      const decimal = decimalType(type);
      const unscaled = decimal && parseDecimal(text, decimal);
      return decimal && unscaled !== undefined ? formatDecimal(unscaled, decimal.scale) : undefined;
    }
  }
}
