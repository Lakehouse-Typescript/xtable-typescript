import { getIcebergErrorCode } from 'iceberg-typescript';
import assert from 'node:assert/strict';
import { cp, readFile, readdir, rename, rm, symlink, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { setTimeout as wait } from 'node:timers/promises';
import { createTable, openTable } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { trimHistory } from '../dist/delta-to-iceberg/history.js';
import { syncDeltaToIceberg, syncIcebergToDelta } from '../dist/index.js';
import {
  assertSameRows,
  deltaColumns,
  deltaSchema,
  filesBelow,
  newDelta,
  newIceberg,
  numbers,
  rejectsWith,
  temporaryFolder,
} from './support/tables.mjs';

const mirror = (folder) => join(folder, '_iceberg');

test('creates an Iceberg table and follows appends', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newDelta(folder, { partitionBy: ['part'] });
  table = await table.append(numbers(0, 30));
  const created = await syncDeltaToIceberg(folder);
  assert.deepEqual(
    [created.status, created.sourceVersion, created.formatVersion, created.filesAdded],
    ['created', 1n, 3, 3],
  );
  await assertSameRows(folder, mirror(folder), 30);

  await table.append([{ id: 100n, part: null, text: 'no part' }]);
  const updated = await syncDeltaToIceberg(folder);
  assert.deepEqual([updated.status, updated.filesAdded, updated.filesRemoved], ['updated', 1, 0]);
  await assertSameRows(folder, mirror(folder), 31);

  const iceberg = await LocalTable.open(mirror(folder));
  assert.equal(iceberg.currentSnapshot()['snapshot-id'], updated.snapshotId);
  assert.equal(iceberg.metadataLocation, updated.metadataLocation);
  assert.deepEqual(
    iceberg.spec().fields.map(({ name, transform }) => [name, transform]),
    [['part', 'identity']],
  );
});

test('writes nothing when the table is up to date', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await newDelta(folder);
  await table.append(numbers(0, 3));
  await syncDeltaToIceberg(folder);
  const before = await filesBelow(mirror(folder), /./);
  assert.equal((await syncDeltaToIceberg(folder)).status, 'up-to-date');
  assert.deepEqual(await filesBelow(mirror(folder), /./), before);
});

for (const formatVersion of [2, 3]) {
  test(`carries deleted rows to format version ${formatVersion}`, async (context) => {
    const folder = await temporaryFolder(context);
    let table = await newDelta(folder);
    table = await table.append(numbers(0, 40));
    table = await table.delete({ where: (row) => row.id % 4n === 0n });
    await syncDeltaToIceberg(folder, { formatVersion });
    await assertSameRows(folder, mirror(folder), 30);

    table = await table.delete({ where: (row) => row.id % 5n === 0n });
    const more = await syncDeltaToIceberg(folder);
    assert.deepEqual([more.filesAdded, more.filesRemoved, more.deletesUpdated], [0, 0, 1]);
    await assertSameRows(folder, mirror(folder), 24);

    table = await table.restore(table.version - 1n);
    await syncDeltaToIceberg(folder);
    await assertSameRows(folder, mirror(folder), 30);

    await table.optimize();
    await syncDeltaToIceberg(folder);
    await assertSameRows(folder, mirror(folder), 30);
  });
}

test('follows rows that merge and update change', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newDelta(folder);
  table = await table.append(numbers(0, 20));
  await syncDeltaToIceberg(folder);
  await table.merge(
    numbers(10, 30).map((row) => ({ ...row, text: 'merged' })),
    { keys: ['id'] },
  );
  await syncDeltaToIceberg(folder);
  await assertSameRows(folder, mirror(folder), 30);
});

test('upgrades a table when it starts to need version 3', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newDelta(folder, { deletionVectors: false });
  table = await table.append(numbers(0, 10));
  assert.equal((await syncDeltaToIceberg(folder)).formatVersion, 2);
  await table.delete({ where: (row) => row.id === 3n });
  assert.equal((await syncDeltaToIceberg(folder, { formatVersion: 3 })).formatVersion, 3);
  await assertSameRows(folder, mirror(folder), 9);
  await assert.rejects(
    syncDeltaToIceberg(folder, { formatVersion: 2 }),
    rejectsWith('INVALID_ARGUMENT', /rebuild/),
  );
  assert.equal((await syncDeltaToIceberg(folder, { formatVersion: 2, rebuild: true })).formatVersion, 2);
  await assertSameRows(folder, mirror(folder), 9);
});

test('a rebuild follows the previous metadata codec and remains writable', async (context) => {
  const folder = await temporaryFolder(context);
  const source = await (await newDelta(folder)).append(numbers(0, 4));
  await syncDeltaToIceberg(folder);
  const previous = await LocalTable.open(mirror(folder));
  await previous.updateProperties({ 'write.metadata.compression-codec': 'gzip' });
  const result = await syncDeltaToIceberg(folder, { rebuild: true, formatVersion: 2 });
  assert.match(result.metadataLocation, /\.gz\.metadata\.json$/);
  assert.equal((await LocalTable.open(mirror(folder))).metadataLocation, result.metadataLocation);
  await source.append(numbers(4, 6));
  assert.equal((await syncDeltaToIceberg(folder)).status, 'updated');
  await assertSameRows(folder, mirror(folder), 6);
});

test('keeps field IDs while the schema changes', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newDelta(folder);
  table = await table.append(numbers(0, 5));
  await syncDeltaToIceberg(folder);
  const ids = async () =>
    Object.fromEntries(
      (await LocalTable.open(mirror(folder))).schema.fields.map(({ id, name }) => [name, id]),
    );
  assert.deepEqual(await ids(), { id: 1, part: 2, text: 3 });

  table = await table.addColumns(deltaSchema({ added: 'integer' }).fields);
  await table.append(numbers(5, 8).map((row) => ({ ...row, added: Number(row.id) })));
  const result = await syncDeltaToIceberg(folder);
  assert.equal(result.schemaChanged, true);
  assert.deepEqual(await ids(), { id: 1, part: 2, text: 3, added: 4 });
  await assertSameRows(folder, mirror(folder), 8);
});

test('converts every type with its statistics', async (context) => {
  const folder = await temporaryFolder(context);
  const columns = {
    byte: 'byte',
    short: 'short',
    int: 'integer',
    long: 'long',
    float: 'float',
    double: 'double',
    decimal: 'decimal(20,4)',
    date: 'date',
    time: 'timestamp',
    local: 'timestamp_ntz',
    flag: 'boolean',
    bytes: 'binary',
    list: { type: 'array', elementType: 'long', containsNull: true },
    map: { type: 'map', keyType: 'string', valueType: 'double', valueContainsNull: true },
    nested: deltaSchema({ x: 'integer', y: { type: 'array', elementType: 'string', containsNull: true } }),
  };
  const table = await createTable(folder, deltaSchema(columns));
  const row = {
    byte: -128,
    short: 32_767,
    int: -(2 ** 31),
    long: 2n ** 62n,
    float: 0.5,
    double: -1e300,
    decimal: '-1234567890123456.7891',
    date: '1969-12-31',
    time: new Date('2024-02-29T12:34:56.789Z'),
    local: -1n,
    flag: false,
    bytes: new Uint8Array([0, 255]),
    list: [1n, null],
    map: new Map([['k', null]]),
    nested: { x: 7, y: ['a', null] },
  };
  const empty = Object.fromEntries(Object.keys(columns).map((name) => [name, null]));
  await table.append([row, empty]);
  await syncDeltaToIceberg(folder);
  await assertSameRows(folder, mirror(folder), 2);

  const [{ file }] = await (await LocalTable.open(mirror(folder))).planFiles();
  const decode = (bytes) => Buffer.from(bytes).readBigInt64LE();
  assert.equal(file.recordCount, 2n);
  assert.equal(decode(file.lowerBounds.get(4)), 2n ** 62n);
  assert.ok(decode(file.upperBounds.get(9)) >= BigInt(Date.parse('2024-02-29T12:34:56.789Z')) * 1000n);
  assert.equal(file.nullCounts.get(1), 1n);
});

test('partitions by typed values', async (context) => {
  const folder = await temporaryFolder(context);
  const columns = { id: 'long', day: 'date', number: 'integer', flag: 'boolean', name: 'string' };
  const table = await createTable(folder, deltaSchema(columns), {
    partitionBy: ['day', 'number', 'flag', 'name'],
  });
  await table.append([
    { id: 1n, day: '1960-05-01', number: 0, flag: false, name: 'a b/ü%20=' },
    { id: 2n, day: '2024-05-01', number: -7, flag: true, name: 'plain' },
    { id: 3n, day: null, number: null, flag: null, name: null },
  ]);
  await syncDeltaToIceberg(folder);
  await assertSameRows(folder, mirror(folder), 3);
  const partitions = (await (await LocalTable.open(mirror(folder))).planFiles()).map(
    ({ file }) => file.partition,
  );
  assert.deepEqual(
    partitions.sort((left, right) => String(left.name).localeCompare(String(right.name))),
    [
      { day: -3532, number: 0, flag: false, name: 'a b/ü%20=' },
      { day: null, number: null, flag: null, name: null },
      { day: 19_844, number: -7, flag: true, name: 'plain' },
    ],
  );
});

test('plans without writing in a dry run', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await newDelta(folder);
  await table.append(numbers(0, 3));
  const plan = await syncDeltaToIceberg(folder, { dryRun: true });
  assert.equal(plan.dryRun, true);
  assert.equal(plan.targetState, 'missing');
  assert.deepEqual([plan.status, plan.filesAdded, plan.snapshotId], ['created', 1, undefined]);
  assert.deepEqual(await filesBelow(folder, /_iceberg/), []);
  await syncDeltaToIceberg(folder);
  const existing = await syncDeltaToIceberg(folder, { dryRun: true });
  assert.equal(existing.targetState, 'existing');
  assert.equal(typeof existing.metadataLocation, 'string');
});

test('refuses tables that it did not make', async (context) => {
  const root = await temporaryFolder(context);
  const folder = join(root, 'delta');
  const target = join(root, 'iceberg');
  const table = await newDelta(folder);
  await table.append(numbers(0, 3));

  const own = await newIceberg(target);
  await own.append(numbers(0, 1));
  await assert.rejects(syncDeltaToIceberg(folder, { target }), rejectsWith('TARGET_MISMATCH'));
  await assert.rejects(syncDeltaToIceberg(folder, { target, rebuild: true }), rejectsWith('TARGET_MISMATCH'));
  assert.equal((await LocalTable.open(target)).metadata.snapshots.length, 1);

  const copy = join(root, 'copy');
  await syncDeltaToIceberg(folder, { target: copy });
  const other = join(root, 'other');
  await (await newDelta(other)).append(numbers(5, 6));
  await assert.rejects(
    syncDeltaToIceberg(other, { target: copy }),
    rejectsWith('TARGET_MISMATCH', /another/),
  );
  await syncDeltaToIceberg(other, { target: copy, rebuild: true });
  await assertSameRows(other, copy, 1);
  await assert.rejects(syncIcebergToDelta(copy), rejectsWith('INVALID_ARGUMENT', /copy of a Delta table/));
});

test('keeps both tables in separate folders', async (context) => {
  const root = await temporaryFolder(context);
  const folder = join(root, 'delta');
  await (await newDelta(folder)).append(numbers(0, 3));
  for (const target of [folder, root, join(folder, 'iceberg'), join(folder, '_delta_log', 'x')]) {
    await assert.rejects(syncDeltaToIceberg(folder, { target }), rejectsWith('INVALID_ARGUMENT', /Keep the/));
  }
  const alias = join(root, 'alias');
  await symlink(folder, alias, 'junction');
  await assert.rejects(
    syncDeltaToIceberg(folder, { target: join(alias, 'nested', 'mirror') }),
    rejectsWith('INVALID_ARGUMENT'),
  );
  assert.ok(!(await readdir(folder)).includes('nested'));
  await assert.rejects(syncDeltaToIceberg(join(root, 'none')), rejectsWith('TABLE_NOT_FOUND'));
});

test('an older copy of the Delta source cannot roll back a current mirror', async (context) => {
  const root = await temporaryFolder(context);
  const folder = join(root, 'source');
  const earlier = join(root, 'earlier');
  const target = join(root, 'mirror');
  const table = await (await newDelta(folder)).append(numbers(0, 4));
  await cp(folder, earlier, { recursive: true });
  await table.append(numbers(4, 6));
  const current = await syncDeltaToIceberg(folder, { target });
  for (const dryRun of [true, false]) {
    await assert.rejects(
      syncDeltaToIceberg(earlier, { target, dryRun }),
      rejectsWith('TARGET_MISMATCH', /version 2/),
    );
  }
  assert.equal((await LocalTable.open(target)).metadataLocation, current.metadataLocation);
  await assertSameRows(folder, target, 6);
});

test('sync validates the recorded version and protection of shared files before reporting up-to-date', async (context) => {
  const folder = await temporaryFolder(context);
  await (await newDelta(folder)).append(numbers(0, 3));
  await syncDeltaToIceberg(folder);
  const target = mirror(folder);
  const table = await LocalTable.open(target);
  const changed = await table.updateProperties({ 'gc.enabled': 'true' });
  await assert.rejects(syncDeltaToIceberg(folder), rejectsWith('TARGET_CHANGED', /gc.enabled/));
  const corrupt = await changed.updateProperties({
    'gc.enabled': 'false',
    'xtable.source.version': 'invalid',
  });
  for (const rebuild of [true, false]) {
    await assert.rejects(syncDeltaToIceberg(folder, { rebuild }), rejectsWith('CORRUPT_DATA', /--target/));
  }
  assert.equal((await LocalTable.open(target)).metadataLocation, corrupt.metadataLocation);
});

test('stops when somebody else wrote to the Iceberg table', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await newDelta(folder);
  await table.append(numbers(0, 3));
  await syncDeltaToIceberg(folder);
  await (await LocalTable.open(mirror(folder))).append([{ id: 50n, part: 'x', text: 'foreign' }]);
  await assert.rejects(syncDeltaToIceberg(folder), rejectsWith('TARGET_CHANGED', /rebuild/));
  await syncDeltaToIceberg(folder, { rebuild: true });
  await assertSameRows(folder, mirror(folder), 3);
});

test('builds the copy again after the table moved', async (context) => {
  const root = await temporaryFolder(context);
  const [before, after] = [join(root, 'before'), join(root, 'after')];
  await (await newDelta(before)).append(numbers(0, 3));
  await syncDeltaToIceberg(before);
  await rename(before, after);
  await assert.rejects(syncDeltaToIceberg(after), rejectsWith('TARGET_MISMATCH', /made at/));
  assert.equal((await syncDeltaToIceberg(after, { rebuild: true })).status, 'created');
  await assertSameRows(after, mirror(after), 3);
});

test('keeps the copy when a rebuild cannot finish', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await newDelta(folder);
  const added = await table.append(numbers(0, 3));
  await syncDeltaToIceberg(folder);
  await rm(join(folder, added.files()[0].path));
  await assert.rejects(syncDeltaToIceberg(folder, { rebuild: true }), rejectsWith('UNREADABLE_FILE'));
  assert.equal((await LocalTable.open(mirror(folder))).metadata.snapshots.length, 1);
});

test('a rebuild preview identifies the old snapshot and leaves it readable', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await (await newDelta(folder)).append(numbers(0, 3));
  const first = await syncDeltaToIceberg(folder);
  await table.append(numbers(3, 4));
  const before = await filesBelow(mirror(folder), /./);
  const preview = await syncDeltaToIceberg(folder, { dryRun: true, rebuild: true, formatVersion: 2 });
  assert.equal(preview.targetState, 'existing');
  assert.equal(preview.status, 'created');
  assert.equal(preview.snapshotId, first.snapshotId);
  assert.equal(preview.metadataLocation, first.metadataLocation);
  assert.equal(preview.formatVersion, 2);
  assert.equal(preview.filesAdded, 2);
  assert.deepEqual(await filesBelow(mirror(folder), /./), before);
});

test('a late rebuild failure preserves the previous mirror through retry', async (context) => {
  const folder = await temporaryFolder(context);
  const target = mirror(folder);
  let table = await (await newDelta(folder)).append(numbers(0, 5));
  await syncDeltaToIceberg(folder);
  table = await table.append(numbers(5, 8));
  const last = await syncDeltaToIceberg(folder);
  const previous = await readFile(new URL(last.metadataLocation));
  table = await table.delete({ where: (row) => row.id === 1n });
  table = await table.addColumns(deltaSchema({ quantity: 'integer' }).fields);
  await table.append([{ ...numbers(8, 9)[0], quantity: 42 }]);

  const transaction = LocalTable.prototype.transaction;
  const interrupt = context.mock.method(LocalTable.prototype, 'transaction', async function (...args) {
    await transaction.apply(this, args);
    assert.equal((await LocalTable.open(target)).metadataLocation, last.metadataLocation);
    throw new Error('interrupted after staging');
  });
  await assert.rejects(syncDeltaToIceberg(folder, { rebuild: true }), /interrupted after staging/);
  interrupt.mock.restore();
  assert.deepEqual(await readFile(new URL(last.metadataLocation)), previous);
  const original = await LocalTable.open(target);
  assert.equal(original.currentSnapshot()['snapshot-id'], last.snapshotId);
  assert.equal((await Array.fromAsync(original.scan())).length, 8);

  const rebuilt = await syncDeltaToIceberg(folder, { rebuild: true });
  const current = await LocalTable.open(target);
  assert.equal(current.metadataVersion, original.metadataVersion + 1);
  assert.equal(current.metadataLocation, rebuilt.metadataLocation);
  assert.equal(current.metadata.snapshots.length, 1);
  assert.deepEqual(current.metadata['metadata-log'] ?? [], []);
  assert.equal((await syncDeltaToIceberg(folder)).status, 'up-to-date');
  await assertSameRows(folder, target, 8);
});

test('history expires through the latest unreadable snapshot across repeated schemas', async () => {
  const now = Date.now();
  const metadata = {
    'format-version': 2,
    'current-snapshot-id': 4n,
    'current-schema-id': 1,
    properties: { 'schema.name-mapping.default': JSON.stringify([{ 'field-id': 2, names: ['id'] }]) },
    schemas: [0, 1].map((id) => ({
      'schema-id': id,
      type: 'struct',
      fields: [{ id: id + 1, name: 'id', required: false, type: 'long' }],
    })),
    snapshots: [0, 1, 0, 1, 1]
      .map((id, index) => ({
        'snapshot-id': BigInt(index),
        'schema-id': id,
        'timestamp-ms': now - (4 - index) * 1000,
      }))
      .reverse(),
  };
  const table = { metadata };
  const store = {
    io: {},
    expire: async (original, cutoff) => {
      assert.equal(original, table);
      assert.equal(cutoff, now - 1999);
      return { metadata: { ...metadata, snapshots: metadata.snapshots.slice(0, 2) } };
    },
  };
  const retained = await trimHistory(table, store, { retentionMs: 60_000 });
  assert.equal(retained.metadata.snapshots.length, 2);
  assert.equal(await trimHistory(retained, store, { retentionMs: 60_000 }), retained);
});

test('forgets snapshots after the retention time', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newDelta(folder);
  table = await table.append(numbers(0, 10));
  for (const id of [1n, 2n, 3n]) {
    table = await table.delete({ where: (row) => row.id === id });
    await syncDeltaToIceberg(folder);
  }
  const twoDaysAgo = new Date(Date.now() - 2 * 86_400_000);
  for (const name of await filesBelow(mirror(folder), /\.\w+$/)) {
    await utimes(join(mirror(folder), name), twoDaysAgo, twoDaysAgo);
  }
  await wait(5);
  await table.append(numbers(10, 11));
  await syncDeltaToIceberg(folder, { historyRetentionMs: 0 });
  const { metadata } = await LocalTable.open(mirror(folder));
  assert.equal(metadata.snapshots.length, 1);
  assert.equal((await readdir(join(mirror(folder), 'data'))).length, 1);
  assert.equal((await filesBelow(mirror(folder), /snap-.*\.avro$/)).length, 1);
  await assertSameRows(folder, mirror(folder), 8);
});

test('serializes syncs that run at the same time', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await newDelta(folder);
  await table.append(numbers(0, 10));
  const results = await Promise.all(Array.from({ length: 4 }, () => syncDeltaToIceberg(folder)));
  assert.equal(results.filter(({ status }) => status !== 'up-to-date').length, 1);
  await assertSameRows(folder, mirror(folder), 10);
});

test('stops when the caller aborts', async (context) => {
  const folder = await temporaryFolder(context);
  await (await newDelta(folder)).append(numbers(0, 3));
  const reason = new Error('enough');
  await assert.rejects(syncDeltaToIceberg(folder, { signal: AbortSignal.abort(reason) }), reason);
});

/** Rewrites a commit of the log to look like the work of another writer. */
async function editCommit(folder, version, edit) {
  const file = join(folder, '_delta_log', `${String(version).padStart(20, '0')}.json`);
  const actions = (await readFile(file, 'utf8'))
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line));
  await writeFile(file, `${actions.map((action) => JSON.stringify(edit(action))).join('\n')}\n`);
}

test('previews and writes validate the same typed partition values before creating the mirror', async (context) => {
  for (const [type, value, invalid] of [
    ['integer', 1980, '2025b'],
    ['timestamp', new Date('2024-01-02T03:04:05Z'), '2024-01-02T03:04:05+99:99'],
    ['boolean', true, 'constructor'],
  ]) {
    const folder = await temporaryFolder(context);
    const table = await createTable(folder, deltaSchema({ id: 'long', part: type }), {
      partitionBy: ['part'],
    });
    await table.append([{ id: 1n, part: value }]);
    await editCommit(folder, 1, (action) =>
      action.add ? { add: { ...action.add, partitionValues: { part: invalid } } } : action,
    );
    for (const dryRun of [true, false]) {
      await assert.rejects(
        syncDeltaToIceberg(folder, { dryRun }),
        rejectsWith('CORRUPT_DATA', /column part/),
      );
      assert.deepEqual(await filesBelow(folder, /_iceberg/), []);
    }
  }
});

test('validates reused paths and follows corrected partitions without rewriting the data', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await createTable(folder, deltaSchema({ id: 'long', part: 'integer' }), {
    partitionBy: ['part'],
    deletionVectors: true,
  });
  const source = await table.append([
    { id: 1n, part: 1 },
    { id: 2n, part: 1 },
  ]);
  const original = await syncDeltaToIceberg(folder);
  await source.delete({ where: (row) => row.id === 1n });
  const replace = (part) =>
    editCommit(folder, 2, (action) =>
      action.add ? { add: { ...action.add, partitionValues: { part } } } : action,
    );
  await replace('1x');
  for (const dryRun of [true, false]) {
    await assert.rejects(syncDeltaToIceberg(folder, { dryRun }), rejectsWith('CORRUPT_DATA', /column part/));
    assert.equal((await LocalTable.open(mirror(folder))).metadataLocation, original.metadataLocation);
  }
  await replace('2');
  const preview = await syncDeltaToIceberg(folder, { dryRun: true });
  assert.deepEqual([preview.filesAdded, preview.filesRemoved], [1, 1]);
  const updated = await syncDeltaToIceberg(folder);
  assert.deepEqual([updated.filesAdded, updated.filesRemoved], [1, 1]);
  const target = await LocalTable.open(mirror(folder));
  assert.deepEqual(await Array.fromAsync(target.scan()), [{ id: 2n, part: 2 }]);
});

test('warns about partition times without a time zone', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await createTable(folder, deltaSchema({ id: 'long', time: 'timestamp' }), {
    partitionBy: ['time'],
  });
  await table.append([{ id: 1n, time: new Date('2024-01-02T03:04:05Z') }]);
  assert.deepEqual((await syncDeltaToIceberg(folder, { dryRun: true })).warnings, []);
  await editCommit(folder, 1, (action) =>
    action.add ? { add: { ...action.add, partitionValues: { time: '2024-01-02 03:04:05' } } } : action,
  );
  const { warnings } = await syncDeltaToIceberg(folder);
  assert.deepEqual(warnings, ['1 file with partition times that name no time zone, read here as UTC']);
});

test('warns about partitions that PyIceberg misreads', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await createTable(folder, deltaSchema({ id: 'long', ratio: 'double' }), {
    partitionBy: ['ratio'],
    deletionVectors: true,
  });
  await (
    await table.append([1n, 2n].map((id) => ({ id, ratio: NaN })))
  ).delete({ where: (row) => row.id === 1n });
  const { warnings } = await syncDeltaToIceberg(folder);
  assert.match(warnings.join(), /^Partition column 'ratio' is a double\./);
  await assertSameRows(folder, mirror(folder), 1);
});

test('refuses a file that both formats would read differently', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await createTable(folder, deltaSchema({ id: 'long', Name: 'string' }));
  await table.append([{ id: 1n, Name: 'x' }]);
  const rename = (schema) => schema.replace('"Name"', '"name"');
  await editCommit(folder, 0, (action) =>
    action.metaData
      ? { metaData: { ...action.metaData, schemaString: rename(action.metaData.schemaString) } }
      : action,
  );
  await assert.rejects(
    syncDeltaToIceberg(folder),
    rejectsWith('UNREADABLE_FILE', /spells the column 'Name'/),
  );
});

test('checks its options', async (context) => {
  const folder = await temporaryFolder(context);
  await newDelta(folder);
  for (const options of [
    { formatVersion: 1 },
    { historyRetentionMs: -1 },
    { historyRetentionMs: Number.NaN },
    { concurrency: 0 },
  ]) {
    await assert.rejects(syncDeltaToIceberg(folder, options), rejectsWith('INVALID_ARGUMENT'));
  }
  await assert.rejects(syncDeltaToIceberg('s3://bucket/table'), rejectsWith('INVALID_ARGUMENT', /adapter/));
});

test('copies an empty table and one with every row removed', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newDelta(folder);
  const created = await syncDeltaToIceberg(folder);
  assert.deepEqual([created.status, created.snapshotId], ['created', undefined]);
  await assertSameRows(folder, mirror(folder), 0);
  table = await table.append(numbers(0, 3));
  await syncDeltaToIceberg(folder);
  await table.delete({ where: () => true });
  await syncDeltaToIceberg(folder);
  await assertSameRows(folder, mirror(folder), 0);
  assert.deepEqual((await openTable(folder)).schema.fields.length, Object.keys(deltaColumns).length);
});

test('rejects local URI delimiters before publishing a mirror', async (context) => {
  const root = await temporaryFolder(context);
  for (const name of ['a#b', 'a?b']) {
    const folder = join(root, name);
    await (await newDelta(folder)).append(numbers(0, 1));
    await assert.rejects(syncDeltaToIceberg(folder), rejectsWith('INVALID_ARGUMENT', /local path/i));
    assert.ok(!(await readdir(folder)).includes('_iceberg'));
  }
  const safe = join(root, 'Hà Nội %20');
  await (await newDelta(safe)).append(numbers(0, 1));
  assert.equal((await syncDeltaToIceberg(safe)).status, 'created');
  await assertSameRows(safe, mirror(safe), 1);
});

test('rebuild protects an unreadable mirror and suggests a fresh target', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await newDelta(folder);
  await table.append(numbers(0, 10));
  const { metadataLocation } = await syncDeltaToIceberg(folder);
  const metadata = new URL(metadataLocation);
  await writeFile(metadata, '{broken');
  await assert.rejects(
    syncDeltaToIceberg(folder, { rebuild: true }),
    rejectsWith('CORRUPT_DATA', /--target/),
  );
  assert.equal(await readFile(metadata, 'utf8'), '{broken');
  const target = join(folder, '_recovered');
  await syncDeltaToIceberg(folder, { target });
  await assertSameRows(folder, target, 10);
});

test('an interrupted first sync never publishes an empty local mirror', async (context) => {
  const folder = await temporaryFolder(context);
  await (await newDelta(folder)).append(numbers(0, 10));
  const target = mirror(folder);
  const create = LocalTable.create.bind(LocalTable);
  const interrupt = context.mock.method(LocalTable, 'create', async (...args) => {
    await create(...args);
    await assert.rejects(
      LocalTable.open(target),
      (error) => getIcebergErrorCode(error) === 'CATALOG_NOT_FOUND',
    );
    throw new Error('interrupted before first commit');
  });
  await assert.rejects(syncDeltaToIceberg(folder), /interrupted before first commit/);
  interrupt.mock.restore();
  await assert.rejects(
    LocalTable.open(target),
    (error) => getIcebergErrorCode(error) === 'CATALOG_NOT_FOUND',
  );
  await syncDeltaToIceberg(folder);
  await assertSameRows(folder, target, 10);
  const table = await LocalTable.open(target);
  assert.ok(table.currentSnapshot());
  assert.deepEqual(table.metadata['metadata-log'] ?? [], []);
  assert.doesNotMatch(
    JSON.stringify(table.metadata, (_, value) => (typeof value === 'bigint' ? String(value) : value)),
    /\.xtable-/,
  );
});
