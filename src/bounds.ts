import { decimalType, parseDateDays, parseDecimal, parseInteger, parseLong, parseTimestampMicros } from './values.js';

/** Longest text bound to carry over. Longer values add metadata without better pruning. */
const maxTextBytes = 256;

/** A minimum or maximum from Delta statistics, as JSON text. */
export interface StatisticText {
  readonly text: string;
  readonly isNumber: boolean;
}

/**
 * Encodes a Delta statistic as an Iceberg bound. Returns undefined when the value gives no safe
 * bound, which only turns off file skipping for that column.
 */
export function encodeBound(
  type: string,
  { text, isNumber }: StatisticText,
  side: 'lower' | 'upper',
  storedAsFloat: boolean,
): Uint8Array | undefined {
  switch (type) {
    case 'string':
      return isNumber ? undefined : encodeText(text);
    case 'int':
    case 'date':
      return encodeInt(type === 'int' ? parseInteger(text) : parseDateDays(text));
    case 'long':
      return encodeLong(parseLong(text));
    case 'float':
    case 'double':
      return isNumber ? encodeFloating(Number(text), type, side, storedAsFloat) : undefined;
    case 'timestamp':
    case 'timestamptz':
      return encodeTimestamp(text, side);
    default: {
      const decimal = decimalType(type);
      const unscaled = decimal && parseDecimal(text, decimal);
      return unscaled === undefined ? undefined : encodeUnscaled(unscaled);
    }
  }
}

function encodeText(text: string): Uint8Array | undefined {
  const bytes = Buffer.from(text, 'utf8');
  return bytes.length <= maxTextBytes && text.isWellFormed() ? bytes : undefined;
}

function encodeInt(value: number | undefined): Uint8Array | undefined {
  if (value === undefined) {
    return;
  }
  const bytes = Buffer.alloc(4);
  bytes.writeInt32LE(value);
  return bytes;
}

function encodeLong(value: bigint | undefined): Uint8Array | undefined {
  if (value === undefined || BigInt.asIntN(64, value) !== value) {
    return;
  }
  const bytes = Buffer.alloc(8);
  bytes.writeBigInt64LE(value);
  return bytes;
}

function encodeFloating(
  value: number,
  type: 'float' | 'double',
  side: 'lower' | 'upper',
  storedAsFloat: boolean,
): Uint8Array | undefined {
  // JSON holds the shortest text of a float, which is a different number when read as a double.
  const stored = type === 'float' || storedAsFloat ? Math.fround(value) : value;
  if (!Number.isFinite(stored)) {
    return;
  }
  // The two zeros compare differently across engines, so a zero bound covers both.
  const zero = side === 'lower' ? -0 : 0;
  const bound = stored === 0 ? zero : stored;
  const bytes = Buffer.alloc(type === 'float' ? 4 : 8);
  if (type === 'float') {
    bytes.writeFloatLE(bound);
  } else {
    bytes.writeDoubleLE(bound);
  }
  return bytes;
}

function encodeTimestamp(text: string, side: 'lower' | 'upper'): Uint8Array | undefined {
  const parsed = parseTimestampMicros(text);
  if (!parsed) {
    return;
  }
  // Delta writers cut timestamp statistics to milliseconds, so the real maximum can be later.
  const slack = side === 'upper' && parsed.digits <= 3 ? 999n : 0n;
  return encodeLong(parsed.micros + slack);
}

/** Big-endian two's complement in as few bytes as possible. */
export function encodeUnscaled(value: bigint): Uint8Array {
  const magnitude = value < 0n ? ~value : value;
  const length = Math.floor(magnitude.toString(2).length / 8) + 1;
  const hex = BigInt.asUintN(length * 8, value).toString(16).padStart(length * 2, '0');
  return Buffer.from(hex, 'hex');
}
