import { XTableError } from '../errors.js';
import { ThriftReader } from './thrift.js';

const physicalTypes = [
  'BOOLEAN',
  'INT32',
  'INT64',
  'INT96',
  'FLOAT',
  'DOUBLE',
  'BYTE_ARRAY',
  'FIXED_LEN_BYTE_ARRAY',
] as const;

export type PhysicalType = (typeof physicalTypes)[number];

export type Annotation =
  | { readonly kind: 'string' | 'list' | 'map' | 'enum' | 'date' | 'json' | 'bson' | 'uuid' | 'variant' }
  | { readonly kind: 'decimal'; readonly precision: number; readonly scale: number }
  | {
      readonly kind: 'time' | 'timestamp';
      readonly unit: 'millis' | 'micros' | 'nanos';
      readonly utc: boolean;
    }
  | { readonly kind: 'integer'; readonly bits: number; readonly signed: boolean }
  | { readonly kind: 'other' };

/** A node of the schema tree in a Parquet footer. */
export interface ParquetNode {
  readonly name: string;
  readonly id: number | undefined;
  readonly repetition: 'required' | 'optional' | 'repeated';
  readonly type: PhysicalType | undefined;
  readonly length: number | undefined;
  readonly annotation: Annotation | undefined;
  readonly children: readonly ParquetNode[];
}

export interface ParquetFooter {
  readonly rows: bigint;
  readonly columns: readonly ParquetNode[];
  /** True when at least one column carries a Parquet field ID. */
  readonly hasIds: boolean;
}

/** Reads `length` bytes at `offset`. */
export type RangeReader = (offset: number, length: number) => Promise<Uint8Array>;

const trailerLength = 8;
const firstRead = 64 * 1024;
const plainMagic = 0x3152_4150;
const encryptedMagic = 0x4552_4150;

export async function readFooter(read: RangeReader, size: number, path: string): Promise<ParquetFooter> {
  if (!Number.isSafeInteger(size) || size < 12) {
    throw new XTableError('UNREADABLE_FILE', `Not a Parquet file: ${path}`);
  }
  const exact = async (offset: number, length: number) => {
    const bytes = await read(offset, length);
    if (bytes.byteLength !== length) {
      throw new XTableError('UNREADABLE_FILE', `Unexpected Parquet read length in ${path}`);
    }
    return bytes;
  };
  const tailSize = Math.min(size, firstRead);
  const tail = await exact(size - tailSize, tailSize);
  const view = new DataView(tail.buffer, tail.byteOffset, tail.byteLength);
  const magic = view.getUint32(tail.length - 4, true);
  if (magic === encryptedMagic) {
    throw new XTableError('UNSUPPORTED_FEATURE', `Encrypted Parquet file: ${path}`);
  }
  const length = view.getUint32(tail.length - trailerLength, true);
  if (magic !== plainMagic || length + trailerLength > size - 4) {
    throw new XTableError('UNREADABLE_FILE', `Not a complete Parquet file: ${path}`);
  }
  const start = tail.length - trailerLength - length;
  // The first range already holds the suffix of a large footer.
  const suffix = tail.subarray(Math.max(0, start), tail.length - trailerLength);
  const bytes =
    start >= 0 ? suffix : Buffer.concat([await exact(size - trailerLength - length, -start), suffix], length);
  try {
    return parseFooter(bytes);
  } catch (error) {
    throw new XTableError('UNREADABLE_FILE', `Cannot read the Parquet footer of ${path}`, { cause: error });
  }
}

export function parseFooter(bytes: Uint8Array): ParquetFooter {
  const reader = new ThriftReader(bytes);
  const elements: SchemaElement[] = [];
  let rows: bigint | undefined;
  reader.struct((id) => {
    if (id === 2) {
      reader.list(() => elements.push(readElement(reader)));
      return rows === undefined ? true : 'stop';
    }
    if (id === 3) {
      rows = reader.long();
      // Thrift may serialize fields in either order. Stop once both are available.
      return elements.length ? 'stop' : true;
    }
    return false;
  });
  const [root, ...nodes] = elements;
  if (rows === undefined || rows < 0n || !root || root.type || root.children === undefined) {
    throw new XTableError('CORRUPT_DATA', 'Invalid Parquet schema or row count');
  }
  // Some writers store an ID on the root, which readers ignore.
  const hasIds = nodes.some(({ id }) => id !== undefined);
  const fields = nodes.values();
  const columns = readChildren(fields, root.children, 0);
  if (!fields.next().done) {
    throw new XTableError('CORRUPT_DATA', 'The Parquet schema has extra fields');
  }
  return { rows, columns, hasIds };
}

interface SchemaElement {
  type?: PhysicalType;
  length?: number;
  repetition?: number;
  name: string;
  children?: number;
  converted?: number;
  scale?: number;
  precision?: number;
  id?: number;
  logical?: Annotation;
}

function readElement(reader: ThriftReader): SchemaElement {
  const element: SchemaElement = { name: '' };
  reader.struct((id) => {
    switch (id) {
      case 1: {
        const type = physicalTypes[reader.integer()];
        if (type === undefined) {
          throw new XTableError('CORRUPT_DATA', 'Unknown Parquet physical type');
        }
        element.type = type;
        return true;
      }
      case 2:
        element.length = reader.integer();
        return true;
      case 3:
        element.repetition = reader.integer();
        return true;
      case 4:
        element.name = reader.text();
        return true;
      case 5:
        element.children = reader.integer();
        return true;
      case 6:
        element.converted = reader.integer();
        return true;
      case 7:
        element.scale = reader.integer();
        return true;
      case 8:
        element.precision = reader.integer();
        return true;
      case 9:
        element.id = reader.integer();
        return true;
      case 10:
        element.logical = readLogicalType(reader);
        return true;
      default:
        return false;
    }
  });
  return element;
}

const simpleKinds = new Map<number, Annotation>([
  [1, { kind: 'string' }],
  [2, { kind: 'map' }],
  [3, { kind: 'list' }],
  [4, { kind: 'enum' }],
  [6, { kind: 'date' }],
  [12, { kind: 'json' }],
  [13, { kind: 'bson' }],
  [14, { kind: 'uuid' }],
  [16, { kind: 'variant' }],
]);

function readLogicalType(reader: ThriftReader): Annotation {
  let result: Annotation = { kind: 'other' };
  reader.struct((id) => {
    const simple = simpleKinds.get(id);
    if (simple) {
      result = simple;
      return false;
    }
    switch (id) {
      case 5: {
        const [scale = 0, precision = 0] = readIntegers(reader);
        result = { kind: 'decimal', precision, scale };
        return true;
      }
      case 7:
      case 8:
        result = { kind: id === 7 ? 'time' : 'timestamp', ...readTimeType(reader) };
        return true;
      case 10:
        result = readIntegerType(reader);
        return true;
      default:
        return false;
    }
  });
  return result;
}

function readIntegers(reader: ThriftReader): number[] {
  const values: number[] = [];
  reader.struct((id) => {
    values[id - 1] = reader.integer();
    return true;
  });
  return values;
}

function readTimeType(reader: ThriftReader): { unit: 'millis' | 'micros' | 'nanos'; utc: boolean } {
  let utc = false;
  let unit: 'millis' | 'micros' | 'nanos' = 'micros';
  reader.struct((id, type) => {
    if (id === 1) {
      // The compact protocol stores a boolean field in its type.
      utc = type === 1;
      return true;
    }
    if (id === 2) {
      reader.struct((unitId) => {
        unit = (['millis', 'micros', 'nanos'] as const)[unitId - 1] ?? unit;
        return false;
      });
      return true;
    }
    return false;
  });
  return { unit, utc };
}

function readIntegerType(reader: ThriftReader): Annotation {
  let bits = 32;
  let signed = true;
  reader.struct((id, type) => {
    if (id === 1) {
      bits = reader.byte();
      return true;
    }
    if (id === 2) {
      signed = type === 1;
      return true;
    }
    return false;
  });
  return { kind: 'integer', bits, signed };
}

function integers(signed: boolean): Annotation[] {
  return [8, 16, 32, 64].map((bits) => ({ kind: 'integer', bits, signed }));
}

const decimalConverted = 5;

/** The older annotations of Parquet, at the position of their number in the format. */
const convertedAnnotations: readonly Annotation[] = [
  { kind: 'string' },
  { kind: 'map' },
  { kind: 'map' },
  { kind: 'list' },
  { kind: 'enum' },
  { kind: 'decimal', precision: 0, scale: 0 },
  { kind: 'date' },
  { kind: 'time', unit: 'millis', utc: true },
  { kind: 'time', unit: 'micros', utc: true },
  { kind: 'timestamp', unit: 'millis', utc: true },
  { kind: 'timestamp', unit: 'micros', utc: true },
  ...integers(false),
  ...integers(true),
  { kind: 'json' },
  { kind: 'bson' },
];

function convertedAnnotation({ converted, precision = 0, scale = 0 }: SchemaElement): Annotation | undefined {
  if (converted === undefined) {
    return;
  }
  return converted === decimalConverted
    ? { kind: 'decimal', precision, scale }
    : (convertedAnnotations[converted] ?? { kind: 'other' });
}

function readChildren(
  elements: Iterator<SchemaElement, undefined>,
  count: number,
  depth: number,
): ParquetNode[] {
  if (count < 0) {
    throw new XTableError('CORRUPT_DATA', 'Invalid number of Parquet fields');
  }
  if (depth > 100) {
    throw new XTableError('CORRUPT_DATA', 'The Parquet schema is nested too deeply');
  }
  const nodes: ParquetNode[] = [];
  for (let index = 0; index < count; index++) {
    const element = elements.next().value;
    if (!element) {
      throw new XTableError('CORRUPT_DATA', 'The Parquet schema ends early');
    }
    nodes.push({
      name: element.name,
      id: element.id,
      repetition: (['required', 'optional', 'repeated'] as const)[element.repetition ?? 0] ?? 'optional',
      type: element.type,
      length: element.length,
      annotation: element.logical ?? convertedAnnotation(element),
      children: readChildren(elements, element.children ?? 0, depth + 1),
    });
  }
  return nodes;
}
