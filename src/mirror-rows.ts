import { XTableError } from './errors.js';
import type { IcebergField, IcebergFieldType } from './iceberg-schema.js';
import { isRecord } from './json.js';
import type { MirrorPair, MirrorPin } from './mirror-pair.js';
import { parseDateDays } from './values.js';

export interface MirrorScanOptions<Column extends string = string> {
  /** Top-level fields, including the key columns used for comparison. */
  readonly columns?: readonly Column[];
  readonly signal?: AbortSignal;
}

export type MirrorRow<Column extends string = string> = Record<Column, unknown>;
type Row = MirrorRow;

export interface MirrorRows<R extends Row = Row> {
  readonly pin: MirrorPin;
  readonly delta: AsyncIterable<R>;
  readonly iceberg: AsyncIterable<R>;
}

type Convert = (value: unknown) => unknown;

function date(value: unknown) {
  const days = typeof value === 'string' ? parseDateDays(value) : undefined;
  if (days === undefined) {
    throw new XTableError('CORRUPT_DATA', 'Expected a Delta calendar date');
  }
  return days;
}

function uuid(value: unknown) {
  if (!(value instanceof Uint8Array) || value.length !== 16) {
    throw new XTableError('CORRUPT_DATA', 'Expected a 16-byte Delta value for an Iceberg UUID');
  }
  const hex = Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('hex');
  return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join('-');
}

function convert(value: unknown, fn?: Convert): unknown {
  return fn && value != null ? fn(value) : value;
}

// Compile the few conversions that depend on the published schema once per scan.
function converter(type: IcebergFieldType): Convert | undefined {
  if (type === 'date') {
    return date;
  }
  if (type === 'uuid') {
    return uuid;
  }
  if (typeof type === 'string') {
    return;
  }
  if (type.type === 'struct') {
    return struct(type.fields);
  }
  if (type.type === 'list') {
    const item = converter(type.element);
    if (!item) {
      return;
    }
    return (value) => {
      if (!Array.isArray(value)) {
        throw new XTableError('CORRUPT_DATA', 'Expected a Delta array');
      }
      return value.map((v) => convert(v, item));
    };
  }
  if (type.type === 'map') {
    const key = converter(type.key),
      item = converter(type.value);
    if (!key && !item) {
      return;
    }
    return (value) => {
      if (!(value instanceof Map)) {
        throw new XTableError('CORRUPT_DATA', 'Expected a Delta map');
      }
      const mapped = new Map<unknown, unknown>();
      for (const [k, v] of value) {
        mapped.set(convert(k, key), convert(v, item));
      }
      return mapped;
    };
  }
}

function struct(fields: readonly IcebergField[]): ((value: unknown) => Row) | undefined {
  const edits = fields.flatMap(({ name, type }) => {
    const fn = converter(type);
    return fn ? [{ name, fn }] : [];
  });
  if (!edits.length) {
    return;
  }
  return (value) => {
    if (!isRecord(value)) {
      throw new XTableError('CORRUPT_DATA', 'Expected a Delta struct');
    }
    const copy = { ...value };
    for (const { name, fn } of edits) {
      if (Object.hasOwn(copy, name)) {
        copy[name] = convert(copy[name], fn);
      }
    }
    return copy;
  };
}

// A name chosen at runtime contributes one field from the possible names.
type FixedName<Name extends string, All = Name> = Name extends unknown
  ? [All] extends [Name]
    ? Name
    : never
  : never;
type FixedNames<C extends readonly string[]> = number extends C['length']
  ? never
  : { [I in keyof C]: FixedName<C[I]> }[number];
type ProjectedRow<C extends readonly string[]> = C extends readonly string[]
  ? MirrorRow<FixedNames<C>> & Partial<MirrorRow<C[number]>>
  : never;

/** Scan the same publication in both formats, using Iceberg's date and UUID representations. */
export function scanMirrorPair<const C extends readonly string[]>(
  pair: MirrorPair,
  options: MirrorScanOptions & { readonly columns: C },
): MirrorRows<ProjectedRow<C>>;
export function scanMirrorPair(pair: MirrorPair, options?: MirrorScanOptions): MirrorRows;
export function scanMirrorPair(pair: MirrorPair, options: MirrorScanOptions = {}): MirrorRows {
  const { signal } = options;
  signal?.throwIfAborted();
  const fields = pair.iceberg.schema.fields;
  const columns = options.columns && [...options.columns];
  const selected = columns && new Set(columns);
  if (columns && selected) {
    const names = new Set(fields.map(({ name }) => name));
    if (!columns.length || selected.size !== columns.length || columns.some((name) => !names.has(name))) {
      throw new XTableError('INVALID_ARGUMENT', 'Select distinct top-level fields from the published schema');
    }
  }
  const normalize = struct(selected ? fields.filter(({ name }) => selected.has(name)) : fields);
  const scan = { ...(columns && { columns }), ...(signal && { signal }) };
  async function* delta(): AsyncGenerator<Row> {
    signal?.throwIfAborted();
    for await (const row of pair.delta.scan(scan)) {
      signal?.throwIfAborted();
      yield normalize ? normalize(row) : row;
    }
  }
  async function* iceberg(): AsyncGenerator<Row> {
    signal?.throwIfAborted();
    yield* pair.iceberg.scan(scan);
  }
  return { pin: pair.pin, delta: delta(), iceberg: iceberg() };
}
