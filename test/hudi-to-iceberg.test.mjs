import assert from 'node:assert/strict';
import { cp, readdir, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { createTable, s } from 'hudi-typescript';
import { getIcebergErrorCode } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { syncHudiToIceberg, syncIcebergToDelta } from '../dist/index.js';
import { newIceberg, runCli, temporaryFolder } from './support/tables.mjs';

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
  assert.deepEqual(await readdir(path, { recursive: true }), before);
  const sync = await syncHudiToIceberg(pathToFileURL(path));
  assert.equal(sync.sourceInstant, first.instant);
  assert.equal(sync.status, 'created');
  assert.deepEqual(await read(target), rows);
  const mirror = await LocalTable.open(target);
  assert.equal(mirror.properties()['gc.enabled'], 'false');
  assert.equal((await mirror.planFiles()).length, 2);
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
  assert.equal((await syncHudiToIceberg(path)).status, 'up-to-date');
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
  const { path, table, target } = await source(t);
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
