import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { openTable } from 'delta-typescript';
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import { syncDeltaToIceberg, syncIcebergToDelta } from '../dist/index.js';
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
