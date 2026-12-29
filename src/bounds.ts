import { rawNumber } from './json.js';
import {
  decimalType,
  floorDivide,
  formatDateDays,
  formatDecimal,
  formatTimestampMicros,
  parseDateDays,
  parseDecimal,
  parseInteger,
  parseLong,
  parseTimestampMicros,
} from './values.js';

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
): Buffer | undefined {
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

function view(bytes: Uint8Array): Buffer {
  return Buffer.isBuffer(bytes) ? bytes : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

/** A promoted column can still carry bounds in its original physical width. */
export function invertedBounds(type: string, min: Uint8Array, max: Uint8Array): boolean {
  const lower = view(min);
  const upper = view(max);
  switch (type) {
    case 'string':
      return lower.compare(upper) > 0;
    case 'int':
    case 'date':
    case 'long':
    case 'timestamp':
    case 'timestamptz':
      return (
        (lower.length === 4 ? lower.readInt32LE() : lower.readBigInt64LE()) >
        (upper.length === 4 ? upper.readInt32LE() : upper.readBigInt64LE())
      );
    case 'float':
    case 'double':
      return (
        (lower.length === 4 ? lower.readFloatLE() : lower.readDoubleLE()) >
        (upper.length === 4 ? upper.readFloatLE() : upper.readDoubleLE())
      );
    default:
      return decodeUnscaled(lower) > decodeUnscaled(upper);
  }
}

function decodeUnscaled(data: Buffer): bigint {
  return BigInt.asIntN(data.length * 8, BigInt(`0x${data.toString('hex')}`));
}

function encodeText(text: string): Buffer | undefined {
  const bytes = Buffer.from(text, 'utf8');
  return bytes.length <= maxTextBytes && text.isWellFormed() ? bytes : undefined;
}

export function encodeIntegerBound(type: 'int' | 'long', value: bigint): Buffer | undefined {
  if (type === 'long') {
    return encodeLong(value);
  }
  return BigInt.asIntN(32, value) === value ? encodeInt(Number(value)) : undefined;
}

function encodeInt(value: number | undefined): Buffer | undefined {
  if (value === undefined) {
    return;
  }
  const bytes = Buffer.alloc(4);
  bytes.writeInt32LE(value);
  return bytes;
}

function encodeLong(value: bigint | undefined): Buffer | undefined {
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
): Buffer | undefined {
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

function encodeTimestamp(text: string, side: 'lower' | 'upper'): Buffer | undefined {
  const parsed = parseTimestampMicros(text);
  if (!parsed) {
    return;
  }
  // Delta writers cut timestamp statistics to milliseconds, so the real maximum can be later.
  const slack = side === 'upper' && parsed.digits <= 3 ? 999n : 0n;
  return encodeLong(parsed.micros + slack);
}

/** Big-endian two's complement in as few bytes as possible. */
export function encodeUnscaled(value: bigint): Buffer {
  const magnitude = value < 0n ? ~value : value;
  const length = Math.floor(magnitude.toString(2).length / 8) + 1;
  const hex = BigInt.asUintN(length * 8, value)
    .toString(16)
    .padStart(length * 2, '0');
  return Buffer.from(hex, 'hex');
}

/**
 * Decodes an Iceberg bound as a value for Delta statistics. Returns undefined when Delta has no
 * exact and safe text for it.
 */
export function decodeBound(type: string, bytes: Uint8Array, side: 'lower' | 'upper'): unknown {
  const data = view(bytes);
  switch (type) {
    case 'string':
      return decodeText(data);
    case 'int':
    case 'long':
      return decodeInteger(data);
    case 'float':
    case 'double':
      return decodeFloating(data);
    case 'date': {
      const days = decodeInteger(data);
      return days === undefined ? undefined : ordinaryYear(formatDateDays(Number(days)));
    }
    case 'timestamp':
    case 'timestamptz':
      return decodeTimestamp(data, side, type === 'timestamptz' ? 'Z' : '');
    default: {
      const decimal = decimalType(type);
      return decimal && data.length > 0
        ? rawNumber(formatDecimal(decodeUnscaled(data), decimal.scale))
        : undefined;
    }
  }
}

function decodeText(data: Buffer): string | undefined {
  const text = data.toString('utf8');
  return data.length <= maxTextBytes && Buffer.from(text, 'utf8').equals(data) ? text : undefined;
}

/** Columns keep their old bounds when they widen, so the length tells how a value is stored. */
function decodeInteger(data: Buffer): bigint | undefined {
  if (data.length === 4) {
    return BigInt(data.readInt32LE());
  }
  return data.length === 8 ? data.readBigInt64LE() : undefined;
}

function decodeFloating(data: Buffer): unknown {
  let value = NaN;
  if (data.length === 4) {
    value = data.readFloatLE();
  } else if (data.length === 8) {
    value = data.readDoubleLE();
  }
  if (!Number.isFinite(value)) {
    return;
  }
  return Object.is(value, -0) ? rawNumber('-0.0') : value;
}

/** Delta statistics hold milliseconds, so the bounds move outwards to the next one. */
function decodeTimestamp(data: Buffer, side: 'lower' | 'upper', zone: string): string | undefined {
  const micros = decodeInteger(data);
  if (micros === undefined) {
    return;
  }
  const millis = floorDivide(side === 'lower' ? micros : micros + 999n, 1000n);
  return ordinaryYear(`${formatTimestampMicros(millis * 1000n).slice(0, -3)}${zone}`);
}

/** Years outside of 0001 to 9999 have no text that every reader understands. */
function ordinaryYear(text: string): string | undefined {
  return /^(?!0000)\d{4}-/.test(text) ? text : undefined;
}
