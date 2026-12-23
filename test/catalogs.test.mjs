import assert from 'node:assert/strict';
import { once } from 'node:events';
import { access } from 'node:fs/promises';
import { createServer } from 'node:http';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { openTable } from 'delta-typescript';
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import { RestCatalog } from 'iceberg-typescript/rest';
import { createIcebergRestHandler } from 'iceberg-typescript/server';
import { localFileIO } from 'iceberg-typescript/storage';
import { syncDeltaToIceberg, syncIcebergToDelta } from '../dist/index.js';
import {
  icebergColumns,
  icebergSchema,
  newDelta,
  numbers,
  rejectsWith,
  rowsOf,
  runCli,
  temporaryFolder,
} from './support/tables.mjs';

/** Starts an Iceberg REST catalog that keeps its tables in SQLite. */
async function startCatalogs(context, root) {
  const sql = await SQLiteCatalog.open(join(root, 'catalog.db'), { name: 'lake', warehouse: root });
  const handle = createIcebergRestHandler(sql, { allowUnauthenticated: true });
  const server = createServer(async (request, response) => {
    const chunks = await request.toArray();
    const { status, headers, body } = await handle(
      new Request(new URL(request.url, 'http://127.0.0.1'), {
        method: request.method,
        headers: request.headers,
        ...(chunks.length > 0 && { body: Buffer.concat(chunks) }),
      }),
    ).then(async (reply) => ({
      ...reply,
      status: reply.status,
      headers: reply.headers,
      body: await reply.bytes(),
    }));
    response.writeHead(status, Object.fromEntries(headers)).end(body);
  }).listen(0, '127.0.0.1');
  await once(server, 'listening');
  context.after(async () => {
    server.close();
    server.closeAllConnections();
    await sql.close();
  });
  const url = `http://127.0.0.1:${server.address().port}`;
  const rest = await RestCatalog.connect(url, { fileIO: () => localFileIO });
  await rest.createNamespace(['sales'], { location: pathToFileURL(join(root, 'sales')).href });
  return { sql, rest, url };
}

test('keeps Iceberg tables in SQL and REST catalogs', async (context) => {
  const root = await temporaryFolder(context);
  const catalogs = await startCatalogs(context, root);
  for (const name of ['sql', 'rest']) {
    const catalog = catalogs[name];
    const table = { namespace: ['sales'], name: `orders_${name}` };
    const folder = join(root, 'sales', table.name);
    const target = { catalog, table };
    const same = async () => {
      const iceberg = await catalog.loadTable(table);
      assert.deepEqual(await rowsOf(iceberg), await rowsOf(await openTable(folder)));
      return iceberg;
    };
    let delta = await newDelta(folder, { partitionBy: ['part'] });
    delta = await delta.append(numbers(0, 30));
    assert.equal((await syncDeltaToIceberg(folder, { target })).status, 'created');
    const { metadata } = await same();
    assert.equal(metadata.location, pathToFileURL(folder).href);
    await access(join(folder, '_iceberg', 'metadata'));

    delta = await delta.delete({ where: (row) => row.id % 4n === 0n });
    delta = await delta.append(numbers(30, 33));
    const updated = await syncDeltaToIceberg(folder, { target });
    assert.deepEqual([updated.status, updated.filesAdded, updated.deletesUpdated], ['updated', 3, 3]);
    await same();
    assert.equal((await syncDeltaToIceberg(folder, { target })).status, 'up-to-date');

    assert.equal((await syncDeltaToIceberg(folder, { target, rebuild: true })).status, 'created');
    await same();

    await delta.append(numbers(40, 41));
    const results = await Promise.all(
      Array.from({ length: 3 }, () => syncDeltaToIceberg(folder, { target })),
    );
    assert.equal(results.filter(({ status }) => status === 'updated').length, 1);
    await same();
  }
});

test('copies a catalog table to Delta', async (context) => {
  const root = await temporaryFolder(context);
  const { rest: catalog } = await startCatalogs(context, root);
  const table = { namespace: ['sales'], name: 'events' };
  await catalog.createTable(table, icebergSchema(icebergColumns), {
    formatVersion: 3,
    properties: { 'write.delete.mode': 'merge-on-read' },
  });
  await catalog.append(table, numbers(0, 20));
  const source = { catalog, table };
  const folder = join(root, 'sales', 'events');
  assert.equal((await syncIcebergToDelta(source)).status, 'created');
  await catalog.deleteWhere(table, { column: 'id', op: 'lt', value: 5n });
  assert.equal((await syncIcebergToDelta(source)).deletesUpdated, 1);
  const rows = await rowsOf(await openTable(folder));
  assert.equal(rows.length, 15);
  assert.deepEqual(rows, await rowsOf(await catalog.loadTable(table)));
  await assert.rejects(
    syncIcebergToDelta({ catalog, table: { namespace: ['sales'], name: 'none' } }),
    rejectsWith('TABLE_NOT_FOUND'),
  );
});

test('the command works with a REST catalog', async (context) => {
  const root = await temporaryFolder(context);
  const { rest, url } = await startCatalogs(context, root);
  const folder = join(root, 'sales', 'orders');
  await (await newDelta(folder)).append(numbers(0, 4));
  const toIceberg = ['delta-to-iceberg', folder, '--rest', url, '--target', 'sales.orders'];
  assert.deepEqual(await runCli(toIceberg), { code: 0, out: 'Created, 1 file added\n', error: '' });
  assert.equal((await runCli(toIceberg)).out, 'Up to date\n');
  assert.equal((await rowsOf(await rest.loadTable({ namespace: ['sales'], name: 'orders' }))).length, 4);

  const table = { namespace: ['sales'], name: 'events' };
  await rest.createTable(table, icebergSchema(icebergColumns));
  await rest.append(table, numbers(0, 2));
  const toDelta = await runCli(['iceberg-to-delta', 'sales.events', '--rest', url]);
  assert.deepEqual(toDelta, { code: 0, out: 'Created, 1 file added\n', error: '' });
  assert.equal((await rowsOf(await openTable(join(root, 'sales', 'events')))).length, 2);

  const missing = await runCli(['iceberg-to-delta', 'sales.none', '--rest', url]);
  assert.match(missing.error, /^TABLE_NOT_FOUND: No Iceberg table/);
  const unnamed = await runCli(['delta-to-iceberg', folder, '--rest', url]);
  assert.match(unnamed.error, /^INVALID_ARGUMENT: Name the Iceberg table/);
});
