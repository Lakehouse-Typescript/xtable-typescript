import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { openTable } from 'delta-typescript';
import { createTable, s, MemoryStorage } from 'hudi-typescript';
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import { syncDeltaToIceberg, syncHudiToIceberg, syncIcebergToDelta } from '../dist/index.js';
import { Bucket } from './support/bucket.mjs';
import {
  icebergColumns,
  icebergSchema,
  newDelta,
  numbers,
  rejectsWith,
  rowsOf,
  temporaryFolder,
} from './support/tables.mjs';

const roots = [
  's3://lake/sales',
  's3a://lake/sales',
  'gs://lake/sales',
  'abfss://lake@account.dfs.core.windows.net/sales',
];

for (const root of roots) {
  test(`syncs tables below ${root}`, async (context) => {
    const bucket = new Bucket();
    const { io } = bucket;
    const file = join(await temporaryFolder(context), 'catalog.db');
    const catalog = await SQLiteCatalog.open(file, { name: 'lake', warehouse: root, fileIO: io });
    context.after(() => catalog.close());
    await catalog.createNamespace(['db'], { location: `${root}/db` });

    const orders = { storage: bucket.delta(`${root}/db/orders`), location: `${root}/db/orders` };
    const target = { catalog, table: { namespace: ['db'], name: 'orders' }, io };
    let delta = await newDelta(orders.storage, { partitionBy: ['part'] });
    delta = await delta.append([...numbers(0, 10), { id: 10n, part: 'a b/ü%20', text: 'odd' }]);
    assert.equal((await syncDeltaToIceberg(orders, { target })).status, 'created');
    await delta.delete({ where: (row) => row.id === 4n });
    assert.equal((await syncDeltaToIceberg(orders, { target })).deletesUpdated, 1);
    const iceberg = await catalog.loadTable(target.table);
    assert.ok(iceberg.metadataLocation.startsWith(`${root}/db/orders/_iceberg/metadata/`));
    const rows = await rowsOf(iceberg);
    assert.equal(rows.length, 10);
    assert.deepEqual(rows, await rowsOf(await openTable(orders.storage)));
    const rebuilt = await syncDeltaToIceberg(orders, { target, rebuild: true });
    assert.notEqual(rebuilt.metadataLocation, iceberg.metadataLocation);
    assert.deepEqual(await rowsOf(await catalog.loadTable(target.table)), rows);
    assert.deepEqual(await rowsOf(iceberg), rows);

    const events = { storage: bucket.delta(`${root}/db/events`), location: `${root}/db/events` };
    const source = { catalog, table: { namespace: ['db'], name: 'events' }, io };
    await catalog.createTable(source.table, icebergSchema(icebergColumns), {
      formatVersion: 3,
      properties: { 'write.delete.mode': 'merge-on-read' },
    });
    let table = await catalog.loadTable(source.table);
    table = await table.append(numbers(0, 8));
    assert.equal((await syncIcebergToDelta(source, { target: events })).status, 'created');
    table = await table.deleteWhere({ column: 'id', op: 'lt', value: 3n });
    assert.equal((await syncIcebergToDelta(source, { target: events })).deletesUpdated, 1);
    const copy = await openTable(events.storage);
    assert.equal(copy.files()[0].path.startsWith('data/'), true);
    assert.deepEqual(await rowsOf(copy), await rowsOf(table));
    await assert.rejects(syncIcebergToDelta(source), rejectsWith('INVALID_ARGUMENT', /storage adapter/));
    await assert.rejects(syncDeltaToIceberg(orders), rejectsWith('INVALID_ARGUMENT', /catalog/));
  });
}

test('Hudi storage range reads preserve object keys and publish only Iceberg metadata', async (t) => {
  const root = 's3://lake/sales';
  const bucket = new Bucket();
  const catalog = await SQLiteCatalog.open(':memory:', { name: 'lake', warehouse: root, fileIO: bucket.io });
  t.after(() => catalog.close());
  await catalog.createNamespace(['db'], { location: root + '/db' });
  const location = root + '/db/hudi';
  const storage = new MemoryStorage(location);
  const target = { catalog, table: { namespace: ['db'], name: 'hudi' }, io: bucket.io };
  const source = await createTable(
    storage,
    s.struct({ id: s.string(), region: s.string(), amount: s.integer() }),
    { type: 'copy-on-write', recordKey: 'id', partitionBy: 'region' },
  );
  const first = await source.upsert([
    { id: 'a', region: 'East coast', amount: 2 },
    { id: 'b', region: 'South', amount: 3 },
  ]);
  const exposeFiles = async () => {
    for (const key of storage.keys()) {
      if (key.endsWith('.parquet')) {
        bucket.objects.set(location + '/' + key, await storage.read(key));
      }
    }
  };
  await exposeFiles();
  const before = [...bucket.objects.keys()];
  const reads = [];
  const reader = {
    location: location + '/',
    list: storage.list.bind(storage),
    stat: storage.stat.bind(storage),
    async read(key, range, signal) {
      if (key.endsWith('.parquet') && range) {
        reads.push({ key, range, signal });
      }
      return storage.read(key, range);
    },
  };
  await assert.rejects(syncHudiToIceberg(reader), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(
    syncHudiToIceberg(reader, { target: { ...target, location: location + '/.hoodie' } }),
    { code: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(syncHudiToIceberg({ ...reader, location: 'relative' }, { target }), {
    code: 'INVALID_ARGUMENT',
  });
  await assert.rejects(syncHudiToIceberg({ location: 'relative' }, { target }), {
    code: 'INVALID_ARGUMENT',
  });
  const signal = new AbortController().signal;
  const plan = await syncHudiToIceberg(reader, { target, dryRun: true, signal });
  assert.deepEqual([plan.targetState, plan.filesAdded], ['missing', 2]);
  assert.deepEqual([...bucket.objects.keys()], before);
  assert.ok(reads.some((read) => read.signal === signal && read.range.end > read.range.start));
  const request = { ...reader };
  const operation = syncHudiToIceberg(request, { target });
  request.location = root + '/db/other';
  const created = await operation;
  assert.ok(created.metadataLocation.startsWith(location + '/_iceberg/metadata/'));
  const mirror = await catalog.loadTable(target.table);
  assert.deepEqual((await mirror.planFiles()).map(({ file }) => file.path).sort(), before.sort());
  assert.deepEqual(created.partitionBy, ['region']);
  const filtered = await mirror.planFiles({ where: { op: 'eq', column: 'region', value: 'South' } });
  assert.deepEqual(
    filtered.map(({ file }) => file.partition),
    [{ region: 'South' }],
  );
  assert.deepEqual(await rowsOf(mirror), await rowsOf(first));
  const latest = await first.upsert([{ id: 'a', region: 'East coast', amount: 6 }]);
  await exposeFiles();
  const controller = new AbortController();
  const interrupted = {
    ...reader,
    async read(key, range, signal) {
      const bytes = await reader.read(key, range, signal);
      if (key.endsWith('.parquet')) {
        controller.abort();
      }
      return bytes;
    },
  };
  await assert.rejects(syncHudiToIceberg(interrupted, { target, signal: controller.signal }), {
    name: 'AbortError',
  });
  assert.equal((await catalog.loadTable(target.table)).metadataLocation, created.metadataLocation);
  const changed = await syncHudiToIceberg(storage, { target });
  assert.deepEqual([changed.status, changed.filesAdded, changed.filesRemoved], ['updated', 1, 1]);
  assert.deepEqual(await rowsOf(await catalog.loadTable(target.table)), await rowsOf(latest));
  assert.equal((await syncHudiToIceberg(storage, { target })).status, 'up-to-date');
  assert.equal(
    [...bucket.objects.keys()].some((key) => key.includes('/_iceberg/') && key.endsWith('.parquet')),
    false,
  );
});
