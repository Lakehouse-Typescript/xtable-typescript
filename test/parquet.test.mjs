import assert from 'node:assert/strict';
import { test } from 'node:test';
import { checkReadable } from '../dist/delta-to-iceberg/readable.js';
import { locateColumns } from '../dist/iceberg-to-delta/columns.js';
import { readFooter } from '../dist/parquet/footer.js';
import { logical, parquetFile } from './support/parquet.mjs';
import { rejectsWith } from './support/tables.mjs';

function footerOf(bytes) {
  const reads = [];
  const read = async (offset, length) => {
    reads.push([offset, length]);
    return bytes.subarray(offset, offset + length);
  };
  return readFooter(read, bytes.length, 'a.parquet').then((footer) => ({ footer, reads }));
}

test('reads the schema and row count of a footer', async () => {
  const bytes = parquetFile(
    [
      { name: 'id', type: 'INT64', id: 1, repetition: 'required' },
      { name: 'short', type: 'INT32', logical: logical.integer(16, true) },
      { name: 'price', type: 'FIXED_LEN_BYTE_ARRAY', length: 5, logical: logical.decimal(10, 2) },
      { name: 'old price', type: 'INT32', converted: 5, precision: 9, scale: 3 },
      { name: 'time', type: 'INT64', logical: logical.timestamp('micros', true) },
      { name: 'old time', type: 'INT64', converted: 9 },
      { name: 'point', children: [{ name: 'x', type: 'DOUBLE' }] },
    ],
    { rows: 2 ** 33 },
  );
  const { footer, reads } = await footerOf(bytes);
  assert.equal(footer.rows, 2n ** 33n);
  assert.equal(footer.hasIds, true);
  assert.equal(reads.length, 1);
  assert.deepEqual(
    footer.columns.map(({ name, type, annotation, children }) => [name, type, annotation, children.length]),
    [
      ['id', 'INT64', undefined, 0],
      ['short', 'INT32', { kind: 'integer', bits: 16, signed: true }, 0],
      ['price', 'FIXED_LEN_BYTE_ARRAY', { kind: 'decimal', precision: 10, scale: 2 }, 0],
      ['old price', 'INT32', { kind: 'decimal', precision: 9, scale: 3 }, 0],
      ['time', 'INT64', { kind: 'timestamp', unit: 'micros', utc: true }, 0],
      ['old time', 'INT64', { kind: 'timestamp', unit: 'millis', utc: true }, 0],
      ['point', undefined, undefined, 1],
    ],
  );
});

test('reads a footer that is longer than the first read', async () => {
  const columns = Array.from({ length: 20 }, (_, index) => ({ name: `c${index}`, type: 'INT64' }));
  const bytes = parquetFile(columns, { rows: 7, padding: 100_000 });
  const { footer, reads } = await footerOf(bytes);
  const start = bytes.length - 65536;
  assert.deepEqual(reads, [
    [start, 65536],
    [4, start - 4],
  ]);
  assert.deepEqual([footer.columns.length, footer.rows, footer.hasIds], [20, 7n, false]);
});

test('names files that are not readable Parquet', async () => {
  const columns = [{ name: 'id', type: 'INT64' }];
  await assert.rejects(
    footerOf(parquetFile(columns, { magic: 'PARE' })),
    rejectsWith('UNSUPPORTED_FEATURE', /Encrypted Parquet file: a\.parquet/),
  );
  const file = parquetFile(columns);
  for (const bytes of [Buffer.alloc(4), Buffer.alloc(100), file.subarray(20)]) {
    await assert.rejects(footerOf(bytes), rejectsWith('UNREADABLE_FILE'));
  }
  const broken = Buffer.from(file);
  broken.fill(0xff, 4, 20);
  await assert.rejects(footerOf(broken), rejectsWith('UNREADABLE_FILE', /footer of a\.parquet/));
});

const field = (id, name, type) => ({ id, name, type, required: false });

/** Checks one column of a file in the way that a Delta table without column mapping reads it. */
async function check(type, column, { match = 'name' } = {}) {
  const { footer } = await footerOf(parquetFile([{ name: 'c', ...column }]));
  return checkReadable(footer, 'a.parquet', {
    fields: [field(1, 'c', type)],
    storageNames: new Map(),
    match,
  });
}

test('accepts the stored types that both formats read', async () => {
  const readable = [
    ['long', { type: 'INT32', logical: logical.integer(8, true) }],
    ['int', { type: 'INT32', logical: logical.integer(16, false) }],
    ['double', { type: 'FLOAT' }],
    ['string', { type: 'BYTE_ARRAY', logical: logical.string }],
    ['string', { type: 'BYTE_ARRAY' }],
    ['date', { type: 'INT32', logical: logical.date }],
    ['timestamptz', { type: 'INT64', logical: logical.timestamp('millis', true) }],
    ['decimal(10, 2)', { type: 'INT32', logical: logical.decimal(9, 2) }],
    ['fixed[3]', { type: 'FIXED_LEN_BYTE_ARRAY', length: 3 }],
  ];
  for (const [type, column] of readable) {
    await check(type, column);
  }
  assert.equal((await check('timestamptz', { type: 'INT96' })).int96, true);
  assert.deepEqual([...(await check('double', { type: 'FLOAT' })).floatIds], [1]);
});

test('refuses the stored types that one format reads wrong', async () => {
  const unreadable = [
    ['int', { type: 'INT64' }],
    ['int', { type: 'INT32', logical: logical.integer(32, false) }],
    ['long', { type: 'INT64', logical: logical.timestamp('micros', true) }],
    ['float', { type: 'DOUBLE' }],
    ['timestamptz', { type: 'INT64', logical: logical.timestamp('nanos', true) }],
    ['timestamp', { type: 'INT96' }],
    ['decimal(10, 2)', { type: 'INT64', logical: logical.decimal(10, 3) }],
    ['decimal(10, 2)', { type: 'INT64', logical: logical.decimal(12, 2) }],
    ['string', { type: 'INT32' }],
    ['string', { type: 'BYTE_ARRAY', repetition: 'repeated' }],
    [{ type: 'struct', fields: [] }, { type: 'INT32' }],
  ];
  for (const [type, column] of unreadable) {
    await assert.rejects(check(type, column), rejectsWith('UNREADABLE_FILE', /Column 'c'/));
  }
});

test('checks lists and maps with their entries', async () => {
  const list = { type: 'list', 'element-id': 2, element: 'long', 'element-required': false };
  const threeLevels = (id) => ({
    id: id && 1,
    logical: logical.list,
    children: [{ name: 'list', repetition: 'repeated', children: [{ name: 'element', type: 'INT64', id }] }],
  });
  await check(list, threeLevels(undefined));
  await check(list, threeLevels(2));
  await check(list, {
    logical: logical.list,
    children: [{ name: 'array', type: 'INT64', repetition: 'repeated' }],
  });
  await assert.rejects(
    check(list, { ...threeLevels(undefined), id: 1 }),
    rejectsWith('UNREADABLE_FILE', /field ID none/),
  );
  await assert.rejects(check(list, { type: 'INT64' }), rejectsWith('UNREADABLE_FILE', /expected a list/));

  const map = {
    type: 'map',
    'key-id': 2,
    key: 'string',
    'value-id': 3,
    value: 'int',
    'value-required': false,
  };
  const entries = {
    name: 'key_value',
    repetition: 'repeated',
    children: [
      { name: 'key', type: 'BYTE_ARRAY', logical: logical.string, repetition: 'required' },
      { name: 'value', type: 'INT32' },
    ],
  };
  await check(map, { logical: logical.map, children: [entries] });
  await assert.rejects(check(map, { children: [entries] }), rejectsWith('UNREADABLE_FILE', /expected a map/));
});

test('compares names and field IDs of a Delta file', async () => {
  const column = { type: 'INT64' };
  await check('long', { ...column, id: 1 });
  await assert.rejects(check('long', { ...column, id: 9 }), rejectsWith('UNREADABLE_FILE', /field ID 9/));
  await assert.rejects(check('long', { ...column, name: 'C' }), rejectsWith('UNREADABLE_FILE', /spells/));
  await check('long', { ...column, name: 'other', id: 1 }, { match: 'id' });
  await assert.rejects(
    check('long', column, { match: 'id' }),
    rejectsWith('UNREADABLE_FILE', /Parquet field ID/),
  );
  await check('long', { ...column, name: 'other' }, { match: 'id' });
});

test('finds the columns of an Iceberg file by ID or by name mapping', async () => {
  const locate = async (columns, options = {}) => {
    const { footer } = await footerOf(parquetFile(columns));
    return locateColumns(
      {
        path: 'a.parquet',
        footer,
        mapping: [],
        partition: new Map(),
        partitionIds: new Set(),
        ...options,
      },
      [field(1, 'c', 'long')],
    );
  };
  assert.deepEqual([...(await locate([{ name: 'was', type: 'INT64', id: 1 }])).names], [[1, 'was']]);
  const mapping = [{ 'field-id': 1, names: ['c', 'older'] }];
  assert.deepEqual(
    [...(await locate([{ name: 'older', type: 'INT64' }], { mapping })).names],
    [[1, 'older']],
  );
  await assert.rejects(
    locate([{ name: 'c', type: 'INT64' }]),
    rejectsWith('UNREADABLE_FILE', /no name mapping/),
  );

  // The file lacks the column. Iceberg fills it from an identity partition and Delta reads null.
  const lacking = [{ name: 'x', type: 'INT64', id: 7 }];
  const partition = new Map([[1, 5n]]);
  assert.deepEqual([...(await locate(lacking)).siblings.get(1)], ['x']);
  await assert.rejects(locate(lacking, { partition }), rejectsWith('UNREADABLE_FILE', /partition value/));
  await locate(lacking, { partition, partitionIds: new Set([1]) });
});

test('shares missing-column names within a struct and keeps nested names separate', async () => {
  const columns = Array.from({ length: 64 }, (_, i) => ({ id: i + 1, name: 'C' + i, type: 'INT64' }));
  const { footer } = await footerOf(
    parquetFile([
      ...columns,
      { id: 65, name: 'group', children: [{ id: 66, name: 'Inner', type: 'INT32' }] },
    ]),
  );
  const missing = Array.from({ length: 64 }, (_, i) => field(100 + i, 'added' + i, 'long'));
  const fields = [
    ...columns.map(({ id, name }) => field(id, name, 'long')).reverse(),
    field(65, 'group', { type: 'struct', fields: [field(67, 'x', 'int'), field(68, 'y', 'int')] }),
    ...missing,
  ];
  const { siblings, names } = locateColumns(
    { path: 'old.parquet', footer, mapping: [], partition: new Map(), partitionIds: new Set() },
    fields,
  );
  assert.equal(names.get(64), 'C63');
  assert.equal(siblings.size, missing.length + 2);
  assert.equal(new Set(siblings.values()).size, 2);
  assert.deepEqual(siblings.get(67), new Set(['inner']));
  assert.deepEqual(siblings.get(100), new Set([...columns.map(({ name }) => name.toLowerCase()), 'group']));
});

test('matches aliases in file order and checks physical names on wide files', async () => {
  const columns = Array.from({ length: 64 }, (_, i) => ({ name: 'c' + i, type: 'INT64' }));
  const { footer } = await footerOf(parquetFile(columns));
  const fields = [field(1, 'logical', 'long')];
  const mapping = [{ 'field-id': 1, names: ['c63', 'c2'] }];
  const { names } = locateColumns(
    { path: 'old.parquet', footer, mapping, partition: new Map(), partitionIds: new Set() },
    fields,
  );
  assert.equal(names.get(1), 'c2');

  const schema = { fields, match: 'name', storageNames: new Map([[1, 'C63']]) };
  assert.throws(
    () => checkReadable(footer, 'old.parquet', schema),
    rejectsWith('UNREADABLE_FILE', /spells the column 'c63'/),
  );
  const identified = await footerOf(parquetFile(columns.map((column, i) => ({ ...column, id: i + 1 }))));
  schema.storageNames.set(1, 'c63');
  assert.throws(
    () => checkReadable(identified.footer, 'new.parquet', schema),
    rejectsWith('UNREADABLE_FILE', /field ID 64/),
  );
  checkReadable(identified.footer, 'new.parquet', { ...schema, match: 'id' });
});

test('checks both read lengths before decoding a wide footer', async () => {
  const data = parquetFile([{ name: 'value', type: 'INT32' }], { padding: 100_000 });
  for (const broken of [1, 2]) {
    let call = 0;
    const read = async (offset, length) =>
      data.subarray(offset, offset + length - (++call === broken ? 1 : 0));
    await assert.rejects(
      readFooter(read, data.length, 'wide.parquet'),
      rejectsWith('UNREADABLE_FILE', /wide.parquet/),
    );
  }
  for (const size of [NaN, Infinity, Number.MAX_SAFE_INTEGER + 1, 13.5]) {
    await assert.rejects(
      readFooter(() => assert.fail('unexpected read'), size, 'invalid.parquet'),
      rejectsWith('UNREADABLE_FILE'),
    );
  }
});

test('rejects negative row counts and unused schema elements', async () => {
  for (const options of [{ rows: -1 }, { rootChildren: 0 }, { rootChildren: -1 }, { rootChildren: 2 }]) {
    const bad = parquetFile([{ name: 'value', type: 'INT64' }], options);
    await assert.rejects(footerOf(bad), rejectsWith('UNREADABLE_FILE'));
  }
});

test('the Thrift row count may precede the schema', async () => {
  const data = parquetFile([{ name: 'id', type: 'INT64' }], { rows: 5 });
  // Keep the version field, put field 3 next, then name field 2 explicitly.
  const rows = data.length - 8 - 5;
  assert.deepEqual([...data.subarray(rows, rows + 2)], [0x16, 10]);
  const footer = Buffer.concat([
    data.subarray(4, 6),
    Buffer.of(0x26, 10, 0x09, 4),
    data.subarray(7, rows),
    Buffer.of(0),
  ]);
  const trailer = Buffer.from(data.subarray(-8));
  trailer.writeUInt32LE(footer.length);
  const parsed = await footerOf(Buffer.concat([data.subarray(0, 4), footer, trailer]));
  assert.equal(parsed.footer.rows, 5n);
  assert.equal(parsed.footer.columns[0].name, 'id');
});
