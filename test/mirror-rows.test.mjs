import assert from 'node:assert/strict';
import { join } from 'node:path';
import test from 'node:test';
import { createTable } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { openMirrorPair, scanMirrorPair, syncDeltaToIceberg, syncIcebergToDelta } from '../dist/index.js';
import { deltaSchema, temporaryFolder } from './support/tables.mjs';

test('compare a pinned publication before and after deletes using projected Delta and Iceberg scans', async (t) => {
  const delta = await temporaryFolder(t);
  const iceberg = join(delta, '_iceberg');
  const schema = deltaSchema({ id: 'long', day: 'date', label: 'string', amount: 'decimal(38,9)' });
  const source = await createTable(delta, schema, { deletionVectors: true });
  const row = {
    id: 9007199254740993n,
    day: '1969-12-31',
    label: '1969-12-31',
    amount: '12345678901234567890123456789.987654321',
  };
  const current = await source.append([row, { ...row, id: 0n, day: null }]);
  await syncDeltaToIceberg(delta);
  const before = await openMirrorPair({ delta, iceberg });
  await current.delete({ where: (entry) => entry.id === 0n });
  await syncDeltaToIceberg(delta);
  const latest = scanMirrorPair(await openMirrorPair({ delta, iceberg }));
  const expected = [{ ...row, day: -1 }];
  assert.deepEqual(await Array.fromAsync(latest.delta), expected);
  assert.deepEqual(await Array.fromAsync(latest.iceberg), expected);
  const columns = ['id', 'day'];
  const old = scanMirrorPair(before, { columns });
  columns.push('amount');
  assert.deepEqual(old.pin, before.pin);
  const original = [
    { id: row.id, day: -1 },
    { id: 0n, day: null },
  ];
  assert.deepEqual(await Array.fromAsync(old.delta), original);
  assert.deepEqual(await Array.fromAsync(old.iceberg), original);
  assert.equal((await Array.fromAsync(before.delta.scan()))[0].day, '1969-12-31');
  for (const invalid of [[], ['missing'], ['id', 'id']]) {
    assert.throws(() => scanMirrorPair(before, { columns: invalid }), { code: 'INVALID_ARGUMENT' });
  }
  const controller = new AbortController();
  const pending = scanMirrorPair(before, { signal: controller.signal });
  controller.abort(new Error('stopped'));
  await assert.rejects(Array.fromAsync(pending.delta), /stopped/);
  await assert.rejects(Array.fromAsync(pending.iceberg), /stopped/);
});

test('the Iceberg schema identifies date fields inside lists, map keys and nullable structs', async (t) => {
  const directory = await temporaryFolder(t);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { name: 'id', id: 1, type: 'long', required: false },
      {
        name: 'nested',
        id: 2,
        type: { type: 'struct', fields: [{ name: 'day', id: 3, type: 'date', required: false }] },
        required: false,
      },
      {
        name: 'days',
        id: 4,
        type: { type: 'list', 'element-id': 5, 'element-required': false, element: 'date' },
        required: false,
      },
      {
        name: 'events',
        id: 6,
        type: {
          type: 'map',
          'key-id': 7,
          'value-id': 8,
          'value-required': false,
          key: 'date',
          value: 'date',
        },
        required: false,
      },
    ],
  };
  const source = await LocalTable.create(directory, schema, { formatVersion: 3 });
  const values = [
    {
      id: 1n,
      nested: { day: 2147483647 },
      days: [-2147483648, null, 0],
      events: new Map([
        [-1, 1],
        [120, null],
      ]),
    },
    { id: -1n, nested: null, days: [], events: new Map() },
  ];
  await source.append(values);
  await syncIcebergToDelta(directory);
  const pair = await openMirrorPair({ delta: directory, iceberg: directory });
  const rows = scanMirrorPair(pair);
  assert.deepEqual(await Array.fromAsync(rows.delta), values);
  assert.deepEqual(await Array.fromAsync(rows.iceberg), values);
});

test('conversion preserves literal binary fields, UUID slices and lazy projection', async () => {
  const bytes = Uint8Array.from({ length: 18 }, (_, i) => (i - 1) * 17).subarray(1, 17);
  const input = { id: bytes, data: bytes };
  const calls = [];
  const pair = {
    delta: {
      async *scan(options) {
        calls.push(options.columns);
        yield input;
      },
    },
    iceberg: {
      schema: {
        fields: [
          { name: 'id', type: 'uuid' },
          { name: 'data', type: 'binary' },
        ],
      },
      scan() {
        throw new Error('unrequested scan');
      },
    },
  };
  const scan = scanMirrorPair(pair, { columns: ['id', 'data'] });
  assert.deepEqual(calls, []);
  assert.deepEqual(await Array.fromAsync(scan.delta), [
    { id: '00112233-4455-6677-8899-aabbccddeeff', data: bytes },
  ]);
  assert.deepEqual(calls, [['id', 'data']]);
  assert.equal(input.id, bytes);
  input.id = bytes.subarray(1);
  await assert.rejects(Array.fromAsync(scanMirrorPair(pair).delta), { code: 'CORRUPT_DATA' });
});
