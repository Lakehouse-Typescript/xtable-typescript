/** Writes the parts of the Thrift compact protocol that a Parquet footer needs. */
function varint(value) {
  const bytes = [];
  let rest = BigInt(value);
  while (rest >= 0x80n) {
    bytes.push(Number(rest & 0x7fn) | 0x80);
    rest >>= 7n;
  }
  return [...bytes, Number(rest)];
}

const zigzag = (value) => varint(value < 0 ? -2n * BigInt(value) - 1n : 2n * BigInt(value));
const integer = (value) => ({ type: 5, bytes: zigzag(value) });
const long = (value) => ({ type: 6, bytes: zigzag(value) });
const text = (value) => ({ type: 8, bytes: [...varint(Buffer.byteLength(value)), ...Buffer.from(value)] });
const flag = (value) => ({ type: value ? 1 : 2, bytes: [] });
const byte = (value) => ({ type: 3, bytes: [value] });

function struct(fields) {
  let last = 0;
  const bytes = Object.entries(fields).flatMap(([key, value]) => {
    if (value === undefined) {
      return [];
    }
    const id = Number(key);
    const delta = id - last;
    last = id;
    return [(delta << 4) | value.type, ...value.bytes];
  });
  return { type: 12, bytes: [...bytes, 0] };
}

function list(items) {
  const [first] = items;
  const header =
    items.length < 15 ? [(items.length << 4) | first.type] : [0xf0 | first.type, ...varint(items.length)];
  return { type: 9, bytes: [...header, ...items.flatMap(({ bytes }) => bytes)] };
}

const types = ['BOOLEAN', 'INT32', 'INT64', 'INT96', 'FLOAT', 'DOUBLE', 'BYTE_ARRAY', 'FIXED_LEN_BYTE_ARRAY'];
const repetitions = ['required', 'optional', 'repeated'];

export const logical = {
  string: struct({ 1: struct({}) }),
  map: struct({ 2: struct({}) }),
  list: struct({ 3: struct({}) }),
  date: struct({ 6: struct({}) }),
  decimal: (precision, scale) => struct({ 5: struct({ 1: integer(scale), 2: integer(precision) }) }),
  timestamp: (unit, utc) =>
    struct({
      8: struct({
        1: flag(utc),
        2: struct({ [['millis', 'micros', 'nanos'].indexOf(unit) + 1]: struct({}) }),
      }),
    }),
  integer: (bits, signed) => struct({ 10: struct({ 1: byte(bits), 2: flag(signed) }) }),
};

/** A column: `{ name, type, id, repetition, length, logical, converted, children }`. */
function elements({ name, children, ...column }) {
  const element = struct({
    1: column.type === undefined ? undefined : integer(types.indexOf(column.type)),
    2: column.length === undefined ? undefined : integer(column.length),
    3: integer(repetitions.indexOf(column.repetition ?? 'optional')),
    4: text(name),
    5: children && integer(children.length),
    6: column.converted === undefined ? undefined : integer(column.converted),
    7: column.scale === undefined ? undefined : integer(column.scale),
    8: column.precision === undefined ? undefined : integer(column.precision),
    9: column.id === undefined ? undefined : integer(column.id),
    10: column.logical,
  });
  return [element, ...(children ?? []).flatMap(elements)];
}

/** Bytes of a Parquet file with this schema and no row groups. */
export function parquetFile(
  columns,
  { rows = 0, padding = 0, magic = 'PAR1', rootChildren = columns.length } = {},
) {
  const schema = [struct({ 4: text('root'), 5: integer(rootChildren) }), ...columns.flatMap(elements)];
  const footer = Buffer.from(
    struct({ 1: integer(2), 2: list(schema), 3: long(rows), 6: text('x'.repeat(padding)) }).bytes,
  );
  const length = Buffer.alloc(4);
  length.writeUInt32LE(footer.length);
  return Buffer.concat([Buffer.from('PAR1'), footer, length, Buffer.from(magic)]);
}
