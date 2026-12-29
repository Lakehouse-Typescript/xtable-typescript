import assert from 'node:assert/strict';
import { cp, readdir, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { createTable, MemoryStorage, s } from 'hudi-typescript';
import { hudiFiles } from '../dist/hudi-files.js';
import { planHudiSchema } from '../dist/hudi-schema.js';
import { getIcebergErrorCode } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { syncHudiToIceberg, syncIcebergToDelta } from '../dist/index.js';
import { newIceberg, runCli, temporaryFolder } from './support/tables.mjs';
import { localLocation } from '../dist/locations.js';

const schema = s.struct({ id: s.long(), region: s.string(), amount: s.double().nullable() });
const rows = [
  { id: 9007199254740993n, region: 'East coast', amount: null },
  { id: 2n, region: 'West', amount: 3 },
];
async function source(t, opts = {}) {
  const root = await temporaryFolder(t);
  const path = join(root, 'Hudi orders');
  const table = await createTable(path, schema, {
    type: 'copy-on-write',
    name: 'orders',
    recordKey: 'id',
    ...opts,
  });
  return { path, table, target: join(path, '_iceberg'), outside: join(root, 'mirror') };
}
async function read(path) {
  const table = await LocalTable.open(path);
  const values = [];
  for await (const r of table.scan()) {
    values.push(r);
  }
  return values.sort((a, b) => a.region.localeCompare(b.region));
}

test('Hudi snapshot keeps Parquet files, projects user columns and retries without a new commit', async (t) => {
  const { path, table, target } = await source(t, { partitionBy: 'region' });
  const first = await table.upsert(rows);
  const before = await readdir(path, { recursive: true });
  const preview = await syncHudiToIceberg(path, { dryRun: true });
  assert.equal(preview.status, 'created');
  assert.equal(preview.targetState, 'missing');
  assert.equal(preview.snapshotId, undefined);
  assert.equal(preview.filesAdded, 2);
  assert.deepEqual(preview.partitionBy, ['region']);
  assert.deepEqual(await readdir(path, { recursive: true }), before);
  const sync = await syncHudiToIceberg(pathToFileURL(path));
  assert.equal(sync.sourceInstant, first.instant);
  assert.equal(sync.status, 'created');
  assert.deepEqual(await read(target), rows);
  const mirror = await LocalTable.open(target);
  assert.equal(mirror.properties()['gc.enabled'], 'false');
  assert.equal((await mirror.planFiles()).length, 2);
  assert.deepEqual(sync.partitionBy, ['region']);
  assert.deepEqual(mirror.spec().fields, [
    { name: 'region', transform: 'identity', 'source-id': 2, 'field-id': 1000 },
  ]);
  const where = { op: 'eq', column: 'region', value: 'West' };
  const west = await mirror.planFiles({ where });
  assert.deepEqual(
    west.map(({ file }) => file.partition),
    [{ region: 'West' }],
  );
  assert.deepEqual(await Array.fromAsync(mirror.scan({ where })), [rows[1]]);
  assert.deepEqual(await mirror.planFiles({ where: { ...where, value: 'absent' } }), []);
  assert.equal((await readdir(target, { recursive: true })).filter((f) => f.endsWith('.parquet')).length, 0);
  const again = await syncHudiToIceberg(path);
  assert.equal(again.status, 'up-to-date');
  assert.equal(again.metadataLocation, sync.metadataLocation);
  const changed = { ...rows[0], amount: 12 };
  const second = await first.upsert([changed]);
  const plan = await syncHudiToIceberg(path, { dryRun: true });
  assert.equal(plan.targetState, 'existing');
  assert.equal(plan.metadataLocation, sync.metadataLocation);
  assert.equal(plan.snapshotId, sync.snapshotId);
  assert.deepEqual([plan.status, plan.filesAdded, plan.filesRemoved], ['updated', 1, 1]);
  assert.deepEqual(await read(target), rows);
  await syncHudiToIceberg(path);
  assert.deepEqual(await read(target), [changed, rows[1]]);
  await second.delete({ where: "region = 'West'" });
  await syncHudiToIceberg(path);
  assert.deepEqual(await read(target), [changed]);
  assert.deepEqual(await (await LocalTable.open(target)).planFiles({ where }), []);
  assert.equal((await syncHudiToIceberg(path)).status, 'up-to-date');
});

test('Hudi validates the original target URL before publishing', async (t) => {
  const { path, table, target, outside } = await source(t);
  await table.upsert(rows);
  const url = pathToFileURL(join(path, 'data'));
  const unsafe = syncHudiToIceberg(path, { target: url });
  url.href = pathToFileURL(outside).href;
  await assert.rejects(unsafe, { code: 'INVALID_ARGUMENT' });
  const safe = syncHudiToIceberg(path, { target: url });
  url.href = pathToFileURL(path).href;
  assert.equal((await safe).status, 'created');
  assert.deepEqual(await read(outside), rows);
  await assert.rejects(stat(target), { code: 'ENOENT' });
});

test('Hudi publishes the first snapshot and sync markers together, including after interruption', async (t) => {
  const { path, table, target } = await source(t);
  const latest = await table.upsert(rows);
  const missing = (error) => getIcebergErrorCode(error) === 'CATALOG_NOT_FOUND';
  const create = LocalTable.create.bind(LocalTable);
  const interrupt = t.mock.method(LocalTable, 'create', async (...args) => {
    await create(...args);
    await assert.rejects(LocalTable.open(target), missing);
    throw new Error('interrupted before first commit');
  });
  await assert.rejects(syncHudiToIceberg(path), /interrupted before first commit/);
  interrupt.mock.restore();
  await assert.rejects(LocalTable.open(target), missing);
  const results = await Promise.all([syncHudiToIceberg(path), syncHudiToIceberg(path)]);
  assert.deepEqual(results.map(({ status }) => status).sort(), ['created', 'up-to-date']);
  const mirror = await LocalTable.open(target);
  assert.equal(mirror.metadataVersion, 1);
  assert.equal(mirror.properties()['xtable.source.version'], latest.instant);
  assert.equal(
    mirror.properties()['xtable.target.snapshot-id'],
    String(mirror.currentSnapshot()['snapshot-id']),
  );
  assert.deepEqual(await read(target), rows);
});

test('Hudi supports empty tables, concurrent sync and later appends', async (t) => {
  const { path, table, outside: target } = await source(t);
  const initial = await syncHudiToIceberg(path, { target });
  assert.equal(initial.status, 'created');
  assert.equal((await syncHudiToIceberg(path, { target })).status, 'up-to-date');
  await table.append(rows);
  const attempts = await Promise.all([
    syncHudiToIceberg(path, { target }),
    syncHudiToIceberg(path, { target }),
  ]);
  assert.deepEqual(attempts.map((x) => x.status).sort(), ['up-to-date', 'updated']);
  assert.deepEqual(await read(target), rows);
});

test('a copied Hudi mirror cannot publish files into the original mirror', async (t) => {
  const { path, table, target, outside } = await source(t);
  const first = await table.append(rows);
  await syncHudiToIceberg(path);
  await cp(target, outside, { recursive: true });
  await first.upsert([{ ...rows[0], amount: 12 }]);
  const before = await readdir(target, { recursive: true });
  for (const dryRun of [true, false]) {
    await assert.rejects(syncHudiToIceberg(path, { target: outside, dryRun }), { code: 'TARGET_MISMATCH' });
  }
  assert.deepEqual(await readdir(target, { recursive: true }), before);
  assert.deepEqual(await read(target), rows);
});

test('Hudi sync keeps other tables and independent writes intact', async (t) => {
  const { path, table, target, outside } = await source(t);
  await table.append(rows);
  await newIceberg(outside);
  await assert.rejects(syncHudiToIceberg(path, { target: outside }), { code: 'TARGET_MISMATCH' });
  await syncHudiToIceberg(path);
  await assert.rejects(syncIcebergToDelta(target), /copy of a Hudi table/);
  await (await LocalTable.open(target)).append([{ ...rows[1], id: 3n }]);
  await assert.rejects(syncHudiToIceberg(path), { code: 'TARGET_CHANGED' });
  assert.equal((await read(target)).length, 3);
});

test('Hudi refuses unsafe target locations and unsupported inputs before writing', async (t) => {
  const { path, target } = await source(t);
  for (const location of [path, join(path, '.hoodie'), join(path, 'data'), join(path, '..')]) {
    await assert.rejects(syncHudiToIceberg(path, { target: location }), { code: 'INVALID_ARGUMENT' });
  }
  await assert.rejects(syncHudiToIceberg(path, { signal: AbortSignal.abort() }), { name: 'AbortError' });
  await assert.rejects(syncHudiToIceberg(path, { concurrency: 0 }), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(stat(target), { code: 'ENOENT' });
  const mor = await source(t, { type: 'merge-on-read' });
  await mor.table.upsert(rows);
  await assert.rejects(syncHudiToIceberg(mor.path), { code: 'UNSUPPORTED_FEATURE' });
  await assert.rejects(stat(mor.target), { code: 'ENOENT' });
});

test('CLI previews and creates a Hudi mirror with a custom target', async (t) => {
  const { path, table, outside } = await source(t);
  await table.append(rows);
  const args = ['hudi-to-iceberg', path, '--target', outside, '--json'];
  const preview = await runCli([...args, '--dry-run']);
  assert.equal(preview.code, 0, preview.error);
  assert.equal(JSON.parse(preview.out).dryRun, true);
  await assert.rejects(stat(outside), { code: 'ENOENT' });
  const result = await runCli(args);
  assert.equal(result.code, 0, result.error);
  assert.equal(JSON.parse(result.out).status, 'created');
  assert.deepEqual(await read(outside), rows);
});

test('Hudi preserves decimals, binary data, large integers and timestamp precision', async (t) => {
  const path = join(await temporaryFolder(t), 'types');
  const columns = s.struct({
    id: s.string(),
    flag: s.boolean(),
    num: s.integer(),
    long: s.long(),
    float: s.float(),
    money: s.decimal(12, 2),
    day: s.date(),
    at: s.timestamp(),
    ms: s.timestampMillis(),
    local: s.timestampNtz(),
    bytes: s.binary(),
  });
  const row = {
    id: 'A',
    flag: true,
    num: -2,
    long: 2n ** 60n,
    float: 0.5,
    money: '1234.50',
    day: '2024-02-29',
    at: 1709164800123456n,
    ms: 1709164800123000n,
    local: 5n,
    bytes: new Uint8Array([1, 2]),
  };
  const table = await createTable(path, columns, { type: 'copy-on-write', recordKey: 'id' });
  await table.append([row]);
  const result = await syncHudiToIceberg(path);
  assert.equal(result.formatVersion, 2);
  const mirror = await LocalTable.open(join(path, '_iceberg'));
  assert.deepEqual(await Array.fromAsync(mirror.scan()), [{ ...row, day: Date.UTC(2024, 1, 29) / 86400000 }]);
});

test('nullable additions retain field IDs, old files, and the existing mirror', async (t) => {
  const { path, table, target } = await source(t, { partitionBy: 'region' });
  const first = await table.append(rows);
  const created = await syncHudiToIceberg(path);
  const old = await LocalTable.open(target);
  const evolved = await first.addColumns({ memo: s.string().nullable() }, { position: { after: 'id' } });
  const plan = await syncHudiToIceberg(path, { dryRun: true });
  assert.equal(plan.schemaChanged, true);
  assert.equal(plan.status, 'updated');
  assert.equal((await LocalTable.open(target)).metadataLocation, created.metadataLocation);
  const schemaOnly = await syncHudiToIceberg(path);
  assert.equal(schemaOnly.schemaChanged, true);
  assert.equal(schemaOnly.snapshotId, created.snapshotId);
  const current = await LocalTable.open(target);
  assert.equal(current.metadataVersion, old.metadataVersion + 1);
  assert.deepEqual(current.spec(), old.spec());
  assert.equal(current.spec().fields[0]['source-id'], 2);
  assert.deepEqual(
    current.schema.fields.map((f) => [f.name, f.id]),
    [
      ['id', 1],
      ['memo', 4],
      ['region', 2],
      ['amount', 3],
    ],
  );
  assert.deepEqual(
    await read(target),
    rows.map((row) => ({ ...row, memo: null })),
  );
  const next = await evolved.addColumns({ qty: s.integer().nullable() });
  const added = { id: 9n, region: 'South', amount: 4, memo: 'packed', qty: 2 };
  await next.append([added]);
  const result = await syncHudiToIceberg(path);
  assert.equal(result.schemaChanged, true);
  assert.equal(result.filesAdded, 1);
  assert.equal((await LocalTable.open(target)).metadataVersion, current.metadataVersion + 1);
  const expected = rows.map((row) => ({ ...row, memo: null, qty: null }));
  assert.deepEqual(await read(target), [expected[0], added, expected[1]]);
  const again = await syncHudiToIceberg(path);
  assert.equal(again.schemaChanged, false);
  assert.equal(again.status, 'up-to-date');
  assert.equal(again.metadataLocation, result.metadataLocation);
});

test('Hudi renames leave the existing mirror intact', async (t) => {
  const { path, table, target } = await source(t);
  const first = await table.append(rows);
  const created = await syncHudiToIceberg(path);
  await first.renameColumn('amount', 'total');
  for (const dryRun of [true, false]) {
    await assert.rejects(syncHudiToIceberg(path, { dryRun }), { code: 'UNSUPPORTED_FEATURE' });
  }
  assert.equal((await LocalTable.open(target)).metadataLocation, created.metadataLocation);
  assert.deepEqual(await read(target), rows);
});

test('typed keys use stored values across Hive escapes, nulls and composite partitions', async (t) => {
  const path = join(await temporaryFolder(t), 'events');
  const fields = s.struct({ id: s.integer(), region: s.string().nullable(), day: s.date(), seq: s.long() });
  const partitionBy = ['day', 'seq', 'region'];
  const table = await createTable(path, fields, {
    type: 'copy-on-write',
    recordKey: 'id',
    partitionBy,
    hiveStylePartitioning: true,
    'hoodie.datasource.write.partitionpath.urlencode': true,
  });
  const target = join(path, '_iceberg');
  assert.deepEqual((await syncHudiToIceberg(path)).partitionBy, partitionBy);
  assert.deepEqual(
    (await LocalTable.open(target)).spec().fields.map((field) => field['source-id']),
    [3, 4, 2],
  );
  const values = [
    { id: 1, day: '2024-02-29', seq: 9007199254740993n, region: 'München/North + 20%' },
    { id: 2, day: '2024-02-29', seq: 1n, region: null },
    { id: 3, day: '2024-02-29', seq: 2n, region: '' },
  ];
  await table.append(values);
  const sync = await syncHudiToIceberg(path);
  assert.deepEqual(sync.partitionBy, partitionBy);
  assert.deepEqual(sync.warnings, []);
  const mirror = await LocalTable.open(target);
  for (const { id, region, seq } of values) {
    const where = { op: 'eq', column: 'seq', value: seq };
    const planned = await mirror.planFiles({ where });
    assert.deepEqual(
      planned.map(({ file }) => file.partition),
      [{ day: 19782, seq, region }],
    );
    assert.deepEqual(await Array.fromAsync(mirror.scan({ where })), [{ id, day: 19782, seq, region }]);
  }
  assert.equal((await syncHudiToIceberg(path)).status, 'up-to-date');
});

test('mixed partition values keep other constant keys and preserve all rows', async (t) => {
  const path = join(await temporaryFolder(t), 'mixed');
  const table = await createTable(
    path,
    s.struct({ id: s.integer(), region: s.string().nullable(), year: s.integer() }),
    { partitionBy: ['region', 'year'], recordKey: 'id' },
  );
  const input = [
    { id: 1, region: null, year: 2024 },
    { id: 2, region: '', year: 2024 },
  ];
  await table.append(input);
  const plan = await syncHudiToIceberg(path, { dryRun: true });
  assert.deepEqual(plan.partitionBy, ['year']);
  assert.match(plan.warnings.join(' '), /region/);
  const sync = await syncHudiToIceberg(path);
  assert.deepEqual(sync.partitionBy, plan.partitionBy);
  const mirror = await LocalTable.open(join(path, '_iceberg'));
  assert.deepEqual(
    (await mirror.planFiles()).map(({ file }) => file.partition),
    [{ year: 2024 }],
  );
  assert.deepEqual(
    (await Array.fromAsync(mirror.scan())).sort((a, b) => a.id - b.id),
    input,
  );
  assert.equal((await syncHudiToIceberg(path)).status, 'up-to-date');
});

test('a refresh that would break a pinned partition leaves the last snapshot readable', async (t) => {
  const path = join(await temporaryFolder(t), 'pinned');
  const table = await createTable(path, s.struct({ id: s.integer(), region: s.string().nullable() }), {
    partitionBy: 'region',
    recordKey: 'id',
  });
  const first = await table.append([{ id: 1, region: 'South' }]);
  const created = await syncHudiToIceberg(path);
  await first.append([
    { id: 2, region: null },
    { id: 3, region: '' },
  ]);
  for (const dryRun of [true, false]) {
    await assert.rejects(syncHudiToIceberg(path, { dryRun }), { code: 'UNSUPPORTED_FEATURE' });
  }
  const mirror = await LocalTable.open(join(path, '_iceberg'));
  assert.equal(mirror.metadataLocation, created.metadataLocation);
  assert.deepEqual(await Array.fromAsync(mirror.scan()), [{ id: 1, region: 'South' }]);
  const fresh = await syncHudiToIceberg(path, { target: join(path, '..', 'fresh') });
  assert.deepEqual(fresh.partitionBy, []);
});

test('a custom Hudi generator retains SIMPLE keys and keeps timestamps as data', async (t) => {
  const path = join(await temporaryFolder(t), 'transformed');
  const table = await createTable(path, s.struct({ id: s.integer(), region: s.string(), time: s.long() }), {
    partitionBy: ['region:SIMPLE', 'time:TIMESTAMP'],
    recordKey: 'id',
    'hoodie.keygen.timebased.timestamp.type': 'EPOCHMILLISECONDS',
    'hoodie.keygen.timebased.output.dateformat': 'yyyy-MM-dd',
    'hoodie.keygen.timebased.timezone': 'UTC',
  });
  await table.append([{ id: 1, region: 'West', time: 1234n }]);
  const sync = await syncHudiToIceberg(path);
  assert.deepEqual(sync.partitionBy, ['region']);
  assert.match(sync.warnings.join(' '), /time/);
  const mirror = await LocalTable.open(join(path, '_iceberg'));
  assert.deepEqual(
    (await mirror.planFiles()).map(({ file }) => file.partition),
    [{ region: 'West' }],
  );
  await mirror.updateProperties({ 'xtable.target.partition-fields': '[]' });
  await assert.rejects(syncHudiToIceberg(path), { code: 'TARGET_CHANGED' });
});

test('legacy unpartitioned mirrors keep their layout on refresh', async (t) => {
  const { path, table, target } = await source(t, { partitionBy: 'region' });
  await table.append(rows);
  await LocalTable.create(
    target,
    {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'region', type: 'string', required: true },
        { id: 3, name: 'amount', type: 'double', required: false },
      ],
    },
    {
      formatVersion: 2,
      properties: {
        'gc.enabled': 'false',
        'schema.name-mapping.default': JSON.stringify(
          ['id', 'region', 'amount'].map((name, i) => ({ 'field-id': i + 1, names: [name] })),
        ),
        'xtable.source.id': localLocation(path),
        'xtable.source.format': 'HUDI',
      },
    },
  );
  const result = await syncHudiToIceberg(path);
  assert.deepEqual(result.partitionBy, []);
  assert.deepEqual((await LocalTable.open(target)).spec().fields, []);
  assert.deepEqual(await read(target), rows);
  assert.equal((await syncHudiToIceberg(path)).status, 'up-to-date');
});

test('Hudi partition checks reuse only the current file trailer and refresh on the next plan', async (t) => {
  const storage = new MemoryStorage('s3://lake/db/orders');
  const table = await createTable(storage, schema, {
    name: 'orders',
    type: 'copy-on-write',
    recordKey: 'id',
    partitionBy: 'region',
  });
  const data = await table.append(rows);
  const entries = await Promise.all(
    storage
      .keys()
      .filter((path) => path.endsWith('.parquet'))
      .map(async (path) => ({ path, rows: 1n, size: (await storage.stat(path)).size })),
  );
  assert.equal(entries.length, 2);
  const pinned = Object.create(data, { planBaseFiles: { value: async () => entries } });
  const read = storage.read.bind(storage);
  const calls = [];
  t.mock.method(storage, 'read', async (path, ...args) => {
    if (path.endsWith('.parquet')) {
      calls.push(path);
    }
    return read(path, ...args);
  });
  for (const concurrency of [1, 2]) {
    calls.length = 0;
    const plan = await hudiFiles(pinned, storage, planHudiSchema(pinned), undefined, concurrency);
    assert.deepEqual(plan.files.map((file) => file.partition.region).sort(), ['East coast', 'West']);
    assert.deepEqual(calls.sort(), entries.map((row) => row.path).sort());
  }
});
