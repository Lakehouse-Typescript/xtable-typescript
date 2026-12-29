import assert from 'node:assert/strict';
import { cp, readFile, rename, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { FileStorage, openTable } from 'delta-typescript';
import { identity, partitionBy, truncate } from 'iceberg-typescript/metadata';
import { LocalTable } from 'iceberg-typescript/table';
import { stringifyJson } from '../dist/json.js';
import { DeltaStore } from '../dist/delta-store.js';
import { syncDeltaToIceberg, syncIcebergToDelta, XTableError } from '../dist/index.js';
import {
  assertSameRows,
  filesBelow,
  icebergColumns,
  icebergSchema,
  newDelta,
  newIceberg,
  numbers,
  rejectsWith,
  temporaryFolder,
} from './support/tables.mjs';

const byPart = partitionBy(icebergSchema(icebergColumns), [identity('part')]);

test('creates a Delta table and follows appends', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newIceberg(folder, { partitionSpec: byPart });
  table = await table.append(numbers(0, 30));
  const created = await syncIcebergToDelta(folder);
  assert.deepEqual([created.status, created.version, created.filesAdded], ['created', 0n, 3]);
  await assertSameRows(folder, folder, 30);
  assert.deepEqual((await openTable(folder)).metadata.partitionColumns, ['part']);

  table = await table.append(numbers(30, 33));
  const updated = await syncIcebergToDelta(folder);
  assert.deepEqual([updated.status, updated.version, updated.filesAdded], ['updated', 1n, 3]);
  assert.equal(updated.sourceSnapshotId, table.currentSnapshot()['snapshot-id']);
  await assertSameRows(folder, folder, 33);

  const again = await syncIcebergToDelta(folder);
  assert.deepEqual([again.status, again.version], ['up-to-date', 1n]);
});

for (const formatVersion of [2, 3]) {
  test(`carries deleted rows of format version ${formatVersion}`, async (context) => {
    const folder = await temporaryFolder(context);
    let table = await newIceberg(folder, { formatVersion });
    table = await table.append(numbers(0, 40));
    table = await table.append(numbers(40, 50));
    await syncIcebergToDelta(folder);
    table = await table.deleteWhere({ column: 'id', op: 'lt', value: 7n });
    const deleted = await syncIcebergToDelta(folder);
    assert.deepEqual([deleted.filesAdded, deleted.filesRemoved, deleted.deletesUpdated], [0, 0, 1]);
    await assertSameRows(folder, folder, 43);
    await table.deleteWhere({ column: 'id', op: 'in', values: [20n, 45n] });
    assert.equal((await syncIcebergToDelta(folder)).deletesUpdated, 2);
    await assertSameRows(folder, folder, 41);
  });
}

test('drops a file that lost every row', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newIceberg(folder);
  table = await table.append(numbers(0, 3));
  await syncIcebergToDelta(folder);
  await table.deleteWhere({ column: 'id', op: 'gte', value: 0n });
  await syncIcebergToDelta(folder);
  await assertSameRows(folder, folder, 0);
});

test('follows renamed, dropped and added columns', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newIceberg(folder);
  table = await table.append(numbers(0, 5));
  await syncIcebergToDelta(folder);
  assert.equal((await openTable(folder)).metadata.configuration['delta.columnMapping.mode'], undefined);

  table = await table.updateSchema((schema) =>
    schema.renameColumn('text', 'a new name').deleteColumn('part'),
  );
  table = await table.updateSchema((schema) => schema.addColumn('part', 'int'));
  table = await table.append([{ id: 9n, 'a new name': 'x', part: 5 }]);
  const result = await syncIcebergToDelta(folder);
  assert.equal(result.schemaChanged, true);
  await assertSameRows(folder, folder, 6);
  const delta = await openTable(folder);
  assert.deepEqual(
    delta.schema.fields.map(({ name }) => name),
    table.schema.fields.map(({ name }) => name),
  );
  assert.match(delta.metadata.configuration['delta.columnMapping.mode'], /^(?:name|id)$/);
});

test('partitions only by what every file shares', async (context) => {
  const folder = await temporaryFolder(context);
  const partitionSpec = partitionBy(icebergSchema(icebergColumns), [identity('part'), truncate('text', 4)]);
  let table = await newIceberg(folder, { partitionSpec });
  table = await table.append(numbers(0, 9));
  await syncIcebergToDelta(folder);
  assert.deepEqual((await openTable(folder)).metadata.partitionColumns, ['part']);
  await assertSameRows(folder, folder, 9);

  await table.append([{ id: 10n, part: '', text: 'an empty string is not null' }]);
  await syncIcebergToDelta(folder);
  assert.deepEqual((await openTable(folder)).metadata.partitionColumns, []);
  await assertSameRows(folder, folder, 10);
});

test('keeps expanded dates in Parquet while retaining portable identity partitions', async (context) => {
  const folder = await temporaryFolder(context);
  const schema = icebergSchema({ id: 'int', day: 'date', region: 'string' });
  const source = await LocalTable.create(folder, schema, {
    formatVersion: 2,
    partitionSpec: partitionBy(schema, [identity('region'), identity('day')]),
  });
  const table = await source.append([
    { id: 1, day: -719_162, region: 'eu' },
    { id: 2, day: 2_932_896, region: 'eu' },
    { id: 3, day: null, region: 'eu' },
  ]);
  await syncIcebergToDelta(folder);
  const first = await openTable(folder);
  assert.deepEqual(first.metadata.partitionColumns, ['region', 'day']);
  assert.equal((await syncIcebergToDelta(folder)).status, 'up-to-date');
  await table.append([
    { id: 4, day: 2_932_897, region: 'na' },
    { id: 5, day: -2_147_483_648, region: 'na' },
    { id: 6, day: 2_147_483_647, region: 'na' },
  ]);
  await syncIcebergToDelta(folder);
  const delta = await openTable(folder);
  assert.deepEqual(delta.metadata.partitionColumns, ['region']);
  assert.ok(delta.files().every(({ partitionValues }) => !('day' in partitionValues)));
  const rows = (await delta.read()).sort((a, b) => a.id - b.id);
  assert.deepEqual(
    rows.map(({ day }) => day),
    ['0001-01-01', '9999-12-31', null, '+010000-01-01', '-5877641-06-23', '+5881580-07-11'],
  );
  assert.equal((await syncIcebergToDelta(folder)).status, 'up-to-date');
});

test('refreshes expanded dates from an earlier mirror at the same snapshot', async (context) => {
  const folder = await temporaryFolder(context);
  const schema = icebergSchema({ id: 'int', day: 'date' });
  const source = await LocalTable.create(folder, schema, {
    formatVersion: 2,
    partitionSpec: partitionBy(schema, [identity('day')]),
  });
  await source.append([{ id: 1, day: 2_147_483_647 }]);
  await syncIcebergToDelta(folder);
  // Reproduce an older log whose date partition exceeded the Date range.
  const path = join(folder, '_delta_log', '00000000000000000000.json');
  const lines = (await readFile(path, 'utf8')).trim().split('\n');
  const old = lines.flatMap((line) => {
    const action = JSON.parse(line);
    if (action.txn?.appId === 'xtable.target.state') {
      return [];
    }
    if (action.metaData) {
      action.metaData.partitionColumns = ['day'];
    } else if (action.add) {
      action.add.partitionValues = { day: '0NaN-NaN-NaN' };
    } else {
      return [line];
    }
    return [JSON.stringify(action)];
  });
  await writeFile(path, old.join('\n') + '\n');
  const preview = await syncIcebergToDelta(folder, { dryRun: true });
  assert.deepEqual([preview.status, preview.version], ['updated', 0n]);
  const synced = await syncIcebergToDelta(folder);
  assert.deepEqual([synced.status, synced.version], ['updated', 1n]);
  const delta = await openTable(folder);
  assert.deepEqual(delta.metadata.partitionColumns, []);
  assert.deepEqual(await delta.read(), [{ id: 1, day: '+5881580-07-11' }]);
  assert.equal((await syncIcebergToDelta(folder)).status, 'up-to-date');
});

test('declares required columns', async (context) => {
  const folder = await temporaryFolder(context);
  const schema = icebergSchema({ id: 'long', time: 'timestamp' });
  schema.fields[0].required = true;
  const table = await LocalTable.create(folder, schema, { formatVersion: 2 });
  await table.append([{ id: 1n, time: 5n }]);
  await syncIcebergToDelta(folder);
  const { protocol, schema: delta } = await openTable(folder);
  assert.equal(delta.fields[0].nullable, false);
  assert.deepEqual(protocol.writerFeatures, ['invariants', 'timestampNtz']);
  assert.deepEqual(protocol.readerFeatures, ['timestampNtz']);
});

test('writes statistics that Delta can skip files with', async (context) => {
  const folder = await temporaryFolder(context);
  const schema = icebergSchema({
    id: 'long',
    price: 'decimal(10, 2)',
    day: 'date',
    ratio: 'double',
    time: 'timestamptz',
  });
  const table = await LocalTable.create(folder, schema, { formatVersion: 2 });
  await table.append([
    { id: -5n, price: '-1.50', day: -1, ratio: -0.5, time: -1n },
    { id: 9_007_199_254_740_993n, price: '99.99', day: 0, ratio: 2, time: 1_500n },
  ]);
  await syncIcebergToDelta(folder);
  const [{ stats }] = (await openTable(folder)).files();
  assert.match(stats, /"maxValues":\{"id":9007199254740993,"price":99\.99,"day":"1970-01-01"/);
  const { numRecords, minValues, maxValues, nullCount } = JSON.parse(stats);
  assert.equal(numRecords, 2);
  assert.deepEqual(minValues, {
    id: -5,
    price: -1.5,
    day: '1969-12-31',
    ratio: -0.5,
    time: '1969-12-31T23:59:59.999Z',
  });
  assert.equal(maxValues.time, '1970-01-01T00:00:00.002Z');
  assert.deepEqual(nullCount, { id: 0, price: 0, day: 0, ratio: 0, time: 0 });
});

test('removed files stay safe from VACUUM', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newIceberg(folder);
  table = await table.append(numbers(0, 3));
  await syncIcebergToDelta(folder);
  table = await table.deleteWhere({ column: 'id', op: 'gte', value: 0n });
  await table.append(numbers(3, 6));
  const start = Date.now();
  await syncIcebergToDelta(folder);
  const log = await readFile(join(folder, '_delta_log', '00000000000000000001.json'), 'utf8');
  const removed = log
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line).remove)
    .filter(Boolean);
  assert.equal(removed.length, 1);
  assert.ok(removed[0].deletionTimestamp >= start - 60_000);
  const { configuration } = (await openTable(folder)).metadata;
  assert.equal(configuration['delta.deletedFileRetentionDuration'], 'interval 20000 days');
  const files = await filesBelow(folder, /\.parquet$/);
  await (await openTable(folder)).vacuum();
  assert.deepEqual(await filesBelow(folder, /\.parquet$/), files);
});

test('writes a checkpoint after ten versions', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newIceberg(folder);
  for (let version = 0; version <= 10; version++) {
    table = await table.append(numbers(2 * version, 2 * version + 2));
    if (version === 5) {
      table = await table.deleteWhere({ column: 'id', op: 'eq', value: 2n });
    }
    assert.deepEqual((await syncIcebergToDelta(folder)).warnings, []);
  }
  assert.equal((await filesBelow(join(folder, '_delta_log'), /checkpoint\.parquet$/)).length, 1);
  await assertSameRows(folder, folder, 21);
  await table.deleteWhere({ column: 'id', op: 'eq', value: 3n });
  assert.equal((await syncIcebergToDelta(folder)).deletesUpdated, 1);
  await assertSameRows(folder, folder, 20);
});

test('a retry completes an interrupted checkpoint without another Delta commit', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newIceberg(folder);
  const storage = new FileStorage(folder);
  const target = { storage, location: folder };
  const create = storage.create.bind(storage);
  const failure = context.mock.method(storage, 'create', async (key, bytes) => {
    if (key.endsWith('.checkpoint.parquet')) {
      throw new Error('checkpoint interrupted');
    }
    return create(key, bytes);
  });
  for (let i = 0; i <= 10; i++) {
    table = await table.append(numbers(i, i + 1));
    const result = await syncIcebergToDelta(folder, { target });
    if (i === 10) {
      assert.match(result.warnings.join(), /checkpoint interrupted/);
    }
  }
  failure.mock.restore();
  const checkpoints = () => filesBelow(folder, /checkpoint\.parquet$/);
  await syncIcebergToDelta(folder, { dryRun: true });
  assert.deepEqual(await checkpoints(), []);
  const retry = await syncIcebergToDelta(folder);
  assert.deepEqual([retry.status, retry.version, retry.warnings], ['up-to-date', 10n, []]);
  assert.equal((await checkpoints()).length, 1);
  const writes = context.mock.method(storage, 'create');
  await syncIcebergToDelta(folder, { target });
  assert.equal(writes.mock.callCount(), 0);
  await assertSameRows(folder, folder, 11);
});

test('stops when somebody else wrote to the Delta table', async (context) => {
  const folder = await temporaryFolder(context);
  await (await newIceberg(folder)).append(numbers(0, 3));
  await syncIcebergToDelta(folder);
  await (await openTable(folder)).append(numbers(50, 51));
  await assert.rejects(syncIcebergToDelta(folder), rejectsWith('TARGET_CHANGED', /rebuild/));
  const rebuilt = await syncIcebergToDelta(folder, { rebuild: true });
  assert.deepEqual([rebuilt.status, rebuilt.version, rebuilt.filesAdded], ['created', 2n, 1]);
  await assertSameRows(folder, folder, 3);
});

test('refuses tables that it did not make', async (context) => {
  const root = await temporaryFolder(context);
  const folder = join(root, 'iceberg');
  await (await newIceberg(folder)).append(numbers(0, 3));
  const own = join(root, 'own');
  await (await newDelta(own)).append(numbers(0, 1));
  await assert.rejects(syncIcebergToDelta(folder, { target: own }), rejectsWith('TARGET_MISMATCH'));
  await assert.rejects(
    syncIcebergToDelta(folder, { target: own, rebuild: true }),
    rejectsWith('TARGET_MISMATCH'),
  );
  assert.equal((await openTable(own)).version, 1n);
  await syncIcebergToDelta(folder);
  await assert.rejects(syncDeltaToIceberg(folder), rejectsWith('INVALID_ARGUMENT', /copy of an Iceberg/));
  await assert.rejects(syncIcebergToDelta(join(root, 'none')), rejectsWith('TABLE_NOT_FOUND'));
});

test('writes the Delta log to another folder', async (context) => {
  const root = await temporaryFolder(context);
  const [folder, target] = [join(root, 'iceberg'), join(root, 'delta')];
  let table = await newIceberg(folder);
  table = await table.append(numbers(0, 5));
  await table.deleteWhere({ column: 'id', op: 'eq', value: 1n });
  const { warnings } = await syncIcebergToDelta(folder, { target });
  assert.match(warnings.join(), /^1 file outside of/);
  await assertSameRows(new FileStorage(target, { allowExternalFiles: true }), folder, 4);
});

test('plans without writing in a dry run', async (context) => {
  const folder = await temporaryFolder(context);
  await (await newIceberg(folder)).append(numbers(0, 3));
  const plan = await syncIcebergToDelta(folder, { dryRun: true });
  assert.equal(plan.dryRun, true);
  assert.equal(plan.targetState, 'missing');
  assert.deepEqual([plan.status, plan.version, plan.filesAdded], ['created', undefined, 1]);
  assert.deepEqual(await filesBelow(folder, /_delta_log/), []);
  await syncIcebergToDelta(folder);
  const existing = await syncIcebergToDelta(folder, { dryRun: true });
  assert.equal(existing.targetState, 'existing');
  assert.equal(typeof existing.version, 'bigint');
});

test('works after the whole table moved', async (context) => {
  const root = await temporaryFolder(context);
  const [before, after] = [join(root, 'before'), join(root, 'after')];
  await (await newIceberg(before)).append(numbers(0, 3));
  await syncIcebergToDelta(before);
  await rename(before, after);
  assert.equal((await openTable(after)).files().length, 1);
});

test('refuses what Delta cannot hold', async (context) => {
  const root = await temporaryFolder(context);
  const cases = {
    time: { schema: icebergSchema({ id: 'long', at: 'time' }), code: 'UNSUPPORTED_FEATURE' },
    twins: { schema: icebergSchema({ name: 'long', NAME: 'long' }), code: 'UNSUPPORTED_FEATURE' },
  };
  for (const [name, { schema, code }] of Object.entries(cases)) {
    await LocalTable.create(join(root, name), schema, { formatVersion: 3 });
    await assert.rejects(syncIcebergToDelta(join(root, name)), rejectsWith(code));
  }
  const avro = join(root, 'avro');
  await (await newIceberg(avro, { properties: { 'write.format.default': 'avro' } })).append(numbers(0, 1));
  await assert.rejects(syncIcebergToDelta(avro), rejectsWith('UNSUPPORTED_FEATURE', /Parquet/));
});

test('refuses a file that lacks the default value of a column', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await newIceberg(folder);
  table = await table.append(numbers(0, 3));
  await table.updateSchema((schema) => schema.addColumn('extra', 'int', { defaultValue: 5 }));
  await assert.rejects(syncIcebergToDelta(folder), rejectsWith('UNREADABLE_FILE', /default value/));
});

test('serializes syncs that run at the same time', async (context) => {
  const folder = await temporaryFolder(context);
  await (await newIceberg(folder)).append(numbers(0, 10));
  const results = await Promise.all(Array.from({ length: 4 }, () => syncIcebergToDelta(folder)));
  assert.equal(results.filter(({ status }) => status !== 'up-to-date').length, 1);
  assert.equal((await openTable(folder)).version, 0n);
  await assertSameRows(folder, folder, 10);
});

test('a default-target sync cannot roll back a newer concurrent sync', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await (await newIceberg(folder)).append(numbers(0, 3));
  await syncIcebergToDelta(folder);
  const open = DeltaStore.prototype.openIfPresent;
  const pause = context.mock.method(DeltaStore.prototype, 'openIfPresent', async function () {
    pause.mock.restore();
    await table.append(numbers(3, 6));
    const winner = await syncIcebergToDelta(folder, { target: folder });
    assert.equal(winner.version, 1n);
    return open.call(this);
  });
  const result = await syncIcebergToDelta(folder);
  assert.deepEqual([result.status, result.version], ['up-to-date', 1n]);
  await assertSameRows(folder, folder, 6);
});

test('a dry run validates deletion vectors before predicting a successful sync', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await (await newIceberg(folder)).append(numbers(0, 3));
  const deleted = await table.deleteWhere({ column: 'id', op: 'eq', value: 1n });
  const [
    {
      deletes: [{ file }],
    },
  ] = await deleted.planFiles();
  const path = new URL(file.path);
  const bytes = await readFile(path);
  bytes[Number(file.contentOffset) + 4] ^= 1;
  await writeFile(path, bytes);
  for (const dryRun of [true, false]) {
    await assert.rejects(syncIcebergToDelta(folder, { dryRun }), rejectsWith('CORRUPT_DATA', /checksum/));
  }
  assert.deepEqual(await filesBelow(folder, /_delta_log|_xtable/), []);
});

test('aborting while staging a deletion vector leaves the log and old rows intact', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await (await newIceberg(folder)).append(numbers(0, 3));
  await syncIcebergToDelta(folder);
  await table.deleteWhere({ column: 'id', op: 'eq', value: 1n });
  const storage = new FileStorage(folder);
  const create = storage.create.bind(storage);
  const controller = new AbortController();
  context.mock.method(storage, 'create', async (key, bytes) => {
    const stored = await create(key, bytes);
    if (key.startsWith('_xtable/')) {
      controller.abort(new Error('interrupted before commit'));
    }
    return stored;
  });
  const target = { storage, location: folder };
  await assert.rejects(
    syncIcebergToDelta(folder, { target, signal: controller.signal }),
    /interrupted before commit/,
  );
  const before = await openTable(folder);
  assert.equal(before.version, 0n);
  assert.equal((await Array.fromAsync(before.scan())).length, 3);
  assert.deepEqual(await filesBelow(folder, /\.bin$/), []);
  assert.equal((await syncIcebergToDelta(folder)).version, 1n);
  await assertSameRows(folder, folder, 2);
});

test('a lost commit response retains the published deletion vector and retries once', async (context) => {
  const folder = await temporaryFolder(context);
  let table = await (await newIceberg(folder)).append(numbers(0, 5));
  await syncIcebergToDelta(folder);
  table = await table.updateSchema((schema) => schema.addColumn('quantity', 'int'));
  table = await table.append([{ ...numbers(5, 6)[0], quantity: 42 }]);
  await table.deleteWhere({ column: 'id', op: 'eq', value: 1n });
  const storage = new FileStorage(folder);
  const create = storage.create.bind(storage);
  context.mock.method(storage, 'create', async (key, bytes) => {
    const stored = await create(key, bytes);
    if (key.endsWith('.json')) {
      throw new XTableError('UNREADABLE_FILE', 'lost commit response');
    }
    return stored;
  });
  const target = { storage, location: folder };
  await assert.rejects(syncIcebergToDelta(folder, { target }), /lost commit response/);
  const retry = await syncIcebergToDelta(folder);
  assert.deepEqual([retry.status, retry.version], ['up-to-date', 1n]);
  assert.equal((await filesBelow(folder, /\.bin$/)).length, 1);
  await assertSameRows(folder, folder, 5);
});

test('a commit conflict retries the original Delta destination', async (context) => {
  const root = await temporaryFolder(context);
  const folder = join(root, 'orders');
  await (await newIceberg(folder)).append(numbers(0, 3));
  const storage = new FileStorage(folder);
  const other = new FileStorage(join(root, 'other'), { allowExternalFiles: true });
  const target = { storage, location: folder };
  const create = storage.create.bind(storage);
  let attempts = 0;
  context.mock.method(storage, 'create', async (key, bytes) => {
    if (key.endsWith('.json') && ++attempts === 1) {
      return false;
    }
    return create(key, bytes);
  });
  const operation = syncIcebergToDelta(folder, { target });
  target.storage = other;
  target.location = other.root;
  assert.equal((await operation).status, 'created');
  assert.equal(attempts, 2);
  await assertSameRows(folder, folder, 3);
  await assert.rejects(openTable(other), { deltaCode: 'VERSION_ERROR' });
});

test('a storage retry that sees its own log commit keeps the referenced vector', async (context) => {
  const folder = await temporaryFolder(context);
  const source = await (await newIceberg(folder)).append(numbers(0, 5));
  await syncIcebergToDelta(folder);
  await source.deleteWhere({ column: 'id', op: 'eq', value: 1n });
  const storage = new FileStorage(folder);
  const create = storage.create.bind(storage);
  context.mock.method(storage, 'create', async (key, bytes) => {
    const stored = await create(key, bytes);
    // The first response was lost. A retry sees that the key already exists.
    return key.endsWith('.json') ? create(key, bytes) : stored;
  });
  const retry = await syncIcebergToDelta(folder, { target: { storage, location: folder } });
  assert.equal(retry.version, 1n);
  assert.equal((await filesBelow(folder, /\.bin$/)).length, 1);
  await assertSameRows(folder, folder, 4);
});

test('a directory copy cannot silently sync to the original location', async (context) => {
  const root = await temporaryFolder(context);
  const source = join(root, 'source');
  const copy = join(root, 'copy');
  const alias = join(root, 'alias');
  await (await newIceberg(source)).append(numbers(0, 3));
  await cp(source, copy, { recursive: true });
  await syncIcebergToDelta(source);
  const before = await filesBelow(source, /.*/);
  for (const dryRun of [true, false]) {
    await assert.rejects(syncIcebergToDelta(copy, { dryRun }), rejectsWith('TARGET_MISMATCH', /target/));
  }
  assert.deepEqual(await filesBelow(source, /.*/), before);
  await symlink(source, alias, 'junction');
  assert.equal((await syncIcebergToDelta(alias)).status, 'up-to-date');
  assert.equal((await syncIcebergToDelta(copy, { target: copy })).status, 'created');
  await assertSameRows(new FileStorage(copy, { allowExternalFiles: true }), copy, 3);
});

test('rebuild preserves unreadable Delta targets and explains recovery', async (context) => {
  const folder = await temporaryFolder(context);
  const source = await newIceberg(folder);
  await source.append(numbers(0, 10));
  await syncIcebergToDelta(folder);
  const commit = join(folder, '_delta_log', '00000000000000000000.json');
  await writeFile(commit, '{broken');
  for (const target of [undefined, folder]) {
    await assert.rejects(
      syncIcebergToDelta(folder, { target, rebuild: true }),
      rejectsWith('CORRUPT_DATA', /--target/),
    );
    assert.equal(await readFile(commit, 'utf8'), '{broken');
  }
  const target = join(folder, '_recovered');
  await syncIcebergToDelta(folder, { target });
  await assertSameRows(new FileStorage(target, { allowExternalFiles: true }), folder, 10);
});

test('a sync marker ahead of the Delta log leaves externally appended rows intact', async (context) => {
  const folder = await temporaryFolder(context);
  await (await newIceberg(folder)).append(numbers(0, 1));
  await syncIcebergToDelta(folder);
  await (await openTable(folder)).append(numbers(10, 11));
  const commit = join(folder, '_delta_log', '00000000000000000001.json');
  const contents = (await readFile(commit, 'utf8')).trimEnd();
  await writeFile(
    commit,
    contents + '\n' + JSON.stringify({ txn: { appId: 'xtable.target.version', version: 9 } }) + '\n',
  );
  for (const dryRun of [true, false]) {
    await assert.rejects(syncIcebergToDelta(folder, { dryRun }), rejectsWith('TARGET_CHANGED', /ahead/));
  }
  const after = await openTable(folder);
  assert.equal(after.version, 1n);
  assert.deepEqual((await after.read()).map((row) => row.id).sort(), [0n, 10n]);
});

test('a cycle of Iceberg replacements cannot stand in for a known sync', async () => {
  const { assertOnlyRewritten } = await import('../dist/delta-to-iceberg/target.js');
  const snapshots = [1n, 2n].map((id) => ({
    'snapshot-id': id,
    'parent-snapshot-id': 3n - id,
    summary: { operation: 'replace' },
  }));
  const table = {
    properties: () => ({ 'gc.enabled': 'false', 'xtable.target.snapshot-id': '3' }),
    currentSnapshot: () => snapshots[0],
    metadata: { snapshots },
  };
  assert.throws(() => assertOnlyRewritten(table, { name: 'mirror' }), rejectsWith('TARGET_CHANGED'));
});

for (const legacy of [false, true]) {
  test(
    'a matching transaction version from a different writer keeps external rows safe, legacy=' + legacy,
    async (context) => {
      const folder = await temporaryFolder(context);
      const table = await (await newIceberg(folder)).append(numbers(0, 3));
      await syncIcebergToDelta(folder);
      if (legacy) {
        const key = join(folder, '_delta_log', '00000000000000000000.json');
        const lines = (await readFile(key, 'utf8')).trim().split('\n');
        const previous = lines.filter((line) => JSON.parse(line).txn?.appId !== 'xtable.target.state');
        assert.equal(previous.length, lines.length - 1);
        await writeFile(key, previous.join('\n') + '\n');
        assert.equal((await syncIcebergToDelta(folder)).status, 'up-to-date');
      }
      await (
        await openTable(folder)
      ).append(numbers(50, 51), { transaction: { appId: 'xtable.target.version', version: 1 } });
      await assert.rejects(syncIcebergToDelta(folder, { dryRun: true }), rejectsWith('TARGET_CHANGED'));
      await table.append(numbers(3, 4));
      await assert.rejects(syncIcebergToDelta(folder), rejectsWith('TARGET_CHANGED'));
      const current = await openTable(folder);
      assert.equal(current.version, 1n);
      assert.deepEqual((await current.read()).map((row) => row.id).sort(), [0n, 1n, 2n, 50n]);
    },
  );
}

test('a rebuild that removes external rows tells streaming readers the data changed', async (context) => {
  const folder = await temporaryFolder(context);
  await (await newIceberg(folder)).append(numbers(0, 3));
  await syncIcebergToDelta(folder);
  await (await openTable(folder)).append(numbers(50, 51));
  await syncIcebergToDelta(folder, { rebuild: true });
  const log = await readFile(join(folder, '_delta_log', '00000000000000000002.json'), 'utf8');
  const removed = log
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line).remove)
    .filter(Boolean);
  assert.deepEqual(
    removed.map((file) => file.dataChange),
    [true],
  );
  await assertSameRows(folder, folder, 3);
});

test('a Delta checkpoint keeps the mirror markers after old commit JSON expires', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await (await newIceberg(folder)).append(numbers(0, 3));
  await syncIcebergToDelta(folder);
  await (await openTable(folder)).checkpoint();
  await rename(join(folder, '_delta_log', '00000000000000000000.json'), join(folder, 'initial.json'));
  assert.equal((await syncIcebergToDelta(folder)).status, 'up-to-date');
  await table.append(numbers(3, 4));
  assert.equal((await syncIcebergToDelta(folder)).version, 1n);
  await assertSameRows(folder, folder, 4);
});

for (const formatVersion of [2, 3]) {
  test(
    'a restored v' + formatVersion + ' schema with reused IDs refreshes Delta column names',
    async (context) => {
      const root = await temporaryFolder(context);
      const folder = join(root, 'orders');
      const metadata = join(folder, 'metadata');
      const base = await (await newIceberg(folder, { formatVersion })).append(numbers(0, 3));
      await cp(metadata, join(root, 'backup'), { recursive: true });
      const previous = await base.updateSchema((schema) => schema.renameColumn('text', 'original'));
      await syncIcebergToDelta(folder);
      const before = await openTable(folder);
      await rename(metadata, join(root, 'retired'));
      await cp(join(root, 'backup'), metadata, { recursive: true });
      const current = await (
        await LocalTable.open(folder)
      ).updateSchema((schema) => schema.renameColumn('text', 'restored'));
      assert.equal(previous.uuid(), current.uuid());
      assert.equal(previous.schema['schema-id'], current.schema['schema-id']);
      assert.equal(previous.currentSnapshot()['snapshot-id'], current.currentSnapshot()['snapshot-id']);
      const preview = await syncIcebergToDelta(folder, { dryRun: true });
      assert.equal(preview.status, 'updated');
      assert.equal(preview.schemaChanged, true);
      assert.equal((await openTable(folder)).version, before.version);
      const updated = await syncIcebergToDelta(folder);
      assert.equal(updated.version, before.version + 1n);
      assert.equal(updated.schemaChanged, true);
      await assertSameRows(folder, folder, 3);
      assert.equal((await syncIcebergToDelta(folder)).status, 'up-to-date');
    },
  );
}

test('equivalent Iceberg name mappings keep the current Delta version', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await (await newIceberg(folder)).append(numbers(1, 4));
  const key = 'schema.name-mapping.default';
  const mapping = table.schema.fields.map(({ id, name }) => ({ 'field-id': id, names: [name] }));
  const mapped = await table.updateProperties({ [key]: JSON.stringify(mapping) });
  const first = await syncIcebergToDelta(folder);
  const reordered = mapping.map(({ names, 'field-id': id }) => ({ names, 'field-id': id }));
  await mapped.updateProperties({ [key]: JSON.stringify(reordered, null, 2) });
  for (const dryRun of [true, false]) {
    const result = await syncIcebergToDelta(folder, { dryRun });
    assert.equal(result.status, 'up-to-date');
    assert.equal(result.version, first.version);
  }
  assert.equal((await openTable(folder)).version, first.version);
  await assertSameRows(folder, folder, 3);
});

test('Iceberg schema key order is independent of the Delta layout', async (context) => {
  const folder = await temporaryFolder(context);
  const table = await (await newIceberg(folder)).append(numbers(1, 4));
  const first = await syncIcebergToDelta(folder);
  const schemas = table.metadata.schemas.map((schema) => ({
    ...schema,
    fields: schema.fields.map((field) => Object.fromEntries(Object.entries(field).reverse())),
  }));
  await writeFile(new URL(table.metadataLocation), stringifyJson({ ...table.metadata, schemas }));
  const retry = await syncIcebergToDelta(folder);
  assert.equal(retry.status, 'up-to-date');
  assert.equal(retry.version, first.version);
  await assertSameRows(folder, folder, 3);
});

for (const formatVersion of [2, 3]) {
  test(
    'v' + formatVersion + ' publishes only consistent Iceberg statistics and retains adjacent fields',
    async (context) => {
      const root = await temporaryFolder(context),
        folder = join(root, 'target');
      const schema = icebergSchema({ id: 'long', name: 'string', cost: 'decimal(12,2)', day: 'date' });
      const original = await (
        await LocalTable.create(join(root, 'source'), schema, { formatVersion })
      ).append([
        { id: 2n, name: 'b', cost: '-5.60', day: -2 },
        { id: 4n, name: 'd', cost: '-1.20', day: 1 },
      ]);
      const [{ file }] = await original.planFiles();
      const path = join(folder, 'data.parquet');
      const target = await LocalTable.create(folder, schema, { formatVersion });
      await cp(new URL(file.path), path);
      const lowerBounds = new Map(file.lowerBounds),
        upperBounds = new Map(file.upperBounds);
      for (const id of [3, 4]) {
        lowerBounds.set(id, file.upperBounds.get(id));
        upperBounds.set(id, file.lowerBounds.get(id));
      }
      await target.rowDelta(
        {
          addDataFiles: [
            {
              ...file,
              path,
              lowerBounds,
              upperBounds,
              nullCounts: new Map([
                [1, 2n],
                [2, 0n],
                [3, 0n],
                [4, 0n],
              ]),
            },
          ],
        },
        { expectedSnapshotId: null, trustFileMetadata: true },
      );
      await syncIcebergToDelta(folder);
      const delta = await openTable(folder);
      assert.deepEqual(
        (await delta.read({ where: 'id = 2' })).map((r) => r.name),
        ['b'],
      );
      assert.deepEqual(JSON.parse(delta.files()[0].stats), {
        numRecords: 2,
        minValues: { name: 'b' },
        maxValues: { name: 'd' },
        nullCount: { name: 0 },
      });
      assert.equal((await syncIcebergToDelta(folder)).status, 'up-to-date');
    },
  );
  test(
    'v' + formatVersion + ' refreshes corrected Iceberg bounds when a file returns between syncs',
    async (context) => {
      const root = await temporaryFolder(context),
        folder = join(root, 'target');
      const schema = icebergSchema({ id: 'long', name: 'string' });
      const original = await (
        await LocalTable.create(join(root, 'source'), schema, { formatVersion })
      ).append([
        { id: 2n, name: 'b' },
        { id: 4n, name: 'd' },
      ]);
      const [{ file }] = await original.planFiles();
      const path = join(folder, 'data.parquet');
      const target = await LocalTable.create(folder, schema, { formatVersion });
      await cp(new URL(file.path), path);
      const saved = await target.rowDelta(
        { addDataFiles: [{ ...file, path, lowerBounds: file.upperBounds }] },
        { expectedSnapshotId: null, trustFileMetadata: true },
      );
      await syncIcebergToDelta(folder);
      const removed = await saved.rowDelta(
        { removeDataFiles: [(await saved.planFiles())[0].file.path] },
        { trustFileMetadata: true },
      );
      const restored = await removed.rowDelta(
        { addDataFiles: [{ ...file, path }] },
        { trustFileMetadata: true },
      );
      await syncIcebergToDelta(folder, { dryRun: true });
      const before = await openTable(folder);
      assert.equal(before.version, 0n);
      assert.equal(JSON.parse(before.files()[0].stats).minValues.id, 4);
      await syncIcebergToDelta(folder);
      const delta = await openTable(folder);
      assert.deepEqual(
        (await delta.read({ where: 'id = 2' })).map((r) => r.name),
        ['b'],
      );
      const commit = async (version) =>
        (await readFile(join(folder, '_delta_log', String(version).padStart(20, '0') + '.json'), 'utf8'))
          .trim()
          .split('\n')
          .map((s) => JSON.parse(s))
          .filter((a) => a.add);
      const changes = await commit(1);
      assert.equal(changes.length, 1);
      assert.equal(changes[0].add.dataChange, false);
      await restored.append([{ id: 9n, name: 'nine' }]);
      await syncIcebergToDelta(folder);
      assert.equal((await commit(2)).length, 1);
      assert.equal((await syncIcebergToDelta(folder)).status, 'up-to-date');
    },
  );
}
