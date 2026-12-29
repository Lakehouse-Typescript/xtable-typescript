import assert from 'node:assert/strict';
import { once } from 'node:events';
import { access } from 'node:fs/promises';
import { createServer } from 'node:http';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { FileStorage, openTable } from 'delta-typescript';
import { createTable, s } from 'hudi-typescript';
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import { RestCatalog } from 'iceberg-typescript/rest';
import { createIcebergRestHandler } from 'iceberg-typescript/server';
import { localFileIO } from 'iceberg-typescript/storage';
import { IcebergTable } from 'iceberg-typescript/table';
import {
  openMirrorPair,
  syncDeltaToIceberg,
  syncHudiToIceberg,
  syncIcebergToDelta,
  XTableError,
} from '../dist/index.js';
import {
  deltaSchema,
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

test('Delta and Hudi publish to the catalog name and location requested at the start', async (t) => {
  const root = await temporaryFolder(t);
  const catalogs = await startCatalogs(t, root);
  for (const name of ['sql', 'rest']) {
    for (const format of ['delta', 'hudi']) {
      const catalog = catalogs[name];
      const table = { namespace: ['sales'], name: format + '_' + name };
      const requested = structuredClone(table);
      const folder = join(root, 'sales', table.name);
      const target = { catalog, table };
      let source, operation;
      if (format === 'delta') {
        source = await (await newDelta(folder)).append(numbers(0, 2));
        operation = syncDeltaToIceberg(folder, { target });
      } else {
        const hudi = await createTable(folder, s.struct({ id: s.string() }), {
          type: 'copy-on-write',
          recordKey: 'id',
        });
        source = await hudi.upsert([{ id: 'order' }]);
        operation = syncHudiToIceberg(folder, { target });
      }
      table.name += '_other';
      target.location = pathToFileURL(folder).href;
      assert.equal((await operation).status, 'created');
      const mirror = await catalog.loadTable(requested);
      assert.deepEqual(await rowsOf(mirror), await rowsOf(source));
      assert.ok(mirror.metadataLocation.includes('/_iceberg/metadata/'));
      await assert.rejects(catalog.loadTable(table), { icebergCode: 'CATALOG_NOT_FOUND' });
    }
  }
});

test('Iceberg exports read the requested namespace even when the identifier is reused', async (t) => {
  const root = await temporaryFolder(t);
  const { sql, rest } = await startCatalogs(t, root);
  await sql.createNamespace(['billing']);
  for (const [namespace, id] of [
    ['sales', 10],
    ['billing', 20],
  ]) {
    const table = { namespace: [namespace], name: 'orders' };
    await sql.createTable(table, icebergSchema(icebergColumns), { formatVersion: 3 });
    await (await sql.loadTable(table)).append(numbers(id, id + 1));
  }
  for (const [name, catalog] of Object.entries({ sql, rest })) {
    const table = { namespace: ['sales'], name: 'orders' };
    const expected = await rowsOf(await catalog.loadTable(table));
    const target = join(root, 'export_' + name);
    const operation = syncIcebergToDelta({ catalog, table }, { target });
    table.namespace[0] = 'billing';
    assert.equal((await operation).status, 'created');
    const mirror = await openTable(new FileStorage(target, { allowExternalFiles: true }));
    assert.deepEqual(await rowsOf(mirror), expected);
  }
});

test('catalog registration publishes a complete snapshot even when the response gets lost', async (context) => {
  const root = await temporaryFolder(context);
  const { sql: catalog } = await startCatalogs(context, root);
  const table = { namespace: ['sales'], name: 'registered' };
  const folder = join(root, 'sales', 'delta-source');
  const source = await (await newDelta(folder)).append(numbers(0, 6));
  const current = await source.delete({ where: (row) => row.id === 1n });
  const register = catalog.registerTable.bind(catalog);
  const lost = context.mock.method(catalog, 'registerTable', async (id, location, options) => {
    const draft = await IcebergTable.fromMetadata(location, localFileIO);
    assert.deepEqual(await rowsOf(draft), await rowsOf(current));
    assert.equal(draft.properties()['xtable.source.version'], String(current.version));
    await register(id, location, options);
    throw new XTableError('UNREADABLE_FILE', 'lost registration response');
  });
  const target = { catalog, table };
  await assert.rejects(syncDeltaToIceberg(folder, { target }), /lost registration response/);
  lost.mock.restore();
  assert.equal((await syncDeltaToIceberg(folder, { target })).status, 'up-to-date');
  assert.deepEqual(await rowsOf(await catalog.loadTable(table)), await rowsOf(current));
});

test('repeated registration after a lost response keeps the accepted metadata and deletes', async (context) => {
  const root = await temporaryFolder(context);
  const { sql: catalog } = await startCatalogs(context, root);
  const table = { namespace: ['sales'], name: 'orders' };
  const folder = join(root, 'sales', 'orders');
  const source = await (await newDelta(folder)).append(numbers(0, 6));
  const current = await source.delete({ where: (row) => row.id === 1n });
  const register = catalog.registerTable.bind(catalog);
  context.mock.method(catalog, 'registerTable', async (...args) => {
    await register(...args);
    return register(...args);
  });
  const target = { catalog, table };
  const result = await syncDeltaToIceberg(folder, { target });
  assert.equal(result.sourceVersion, current.version);
  assert.deepEqual(await rowsOf(await catalog.loadTable(table)), await rowsOf(current));
  assert.equal((await syncDeltaToIceberg(folder, { target })).status, 'up-to-date');
});

test('SQL and REST rebuilds keep the old catalog pointer until commit', async (context) => {
  const root = await temporaryFolder(context);
  const catalogs = await startCatalogs(context, root);
  for (const name of ['sql', 'rest']) {
    const catalog = catalogs[name];
    const table = { namespace: ['sales'], name: `rebuild_${name}` };
    const folder = join(root, 'sales', table.name);
    const target = { catalog, table };
    const source = await (await newDelta(folder)).append(numbers(0, 5));
    const before = await syncDeltaToIceberg(folder, { target });
    for (const dryRun of [true, false]) {
      await assert.rejects(
        syncDeltaToIceberg(folder, { target, rebuild: true, dryRun, formatVersion: 2 }),
        rejectsWith('UNSUPPORTED_FEATURE', /--target/),
      );
    }
    const updated = await source.delete({ where: (row) => row.id === 2n });
    const replace = catalog.replaceTransaction.bind(catalog);
    const fault = context.mock.method(catalog, 'replaceTransaction', (id, definition, work, ...options) =>
      replace(
        id,
        definition,
        async (transaction) => {
          await work(transaction);
          const original = await catalog.loadTable(table);
          assert.equal(original.metadataLocation, before.metadataLocation);
          assert.deepEqual(await rowsOf(original), await rowsOf(source));
          throw new Error('interrupted before catalog commit');
        },
        ...options,
      ),
    );
    const rebuild = { target, rebuild: true };
    await assert.rejects(syncDeltaToIceberg(folder, rebuild), /interrupted before catalog commit/);
    fault.mock.restore();
    const preview = await syncDeltaToIceberg(folder, { ...rebuild, dryRun: true });
    assert.equal(preview.targetState, 'existing');
    assert.equal(preview.metadataLocation, before.metadataLocation);
    await syncDeltaToIceberg(folder, rebuild);
    assert.deepEqual(await rowsOf(await catalog.loadTable(table)), await rowsOf(updated));
    assert.equal((await syncDeltaToIceberg(folder, { target })).status, 'up-to-date');
  }
});

test('SQL and REST rebuilds retain field IDs through a Delta rename and delete', async (context) => {
  const root = await temporaryFolder(context);
  const catalogs = await startCatalogs(context, root);
  for (const name of ['sql', 'rest']) {
    const catalog = catalogs[name];
    const table = { namespace: ['sales'], name: `rename_${name}` };
    const folder = join(root, 'sales', table.name);
    const target = { catalog, table };
    const orders = await newDelta(folder, { columnMapping: 'name', partitionBy: ['part'] });
    const source = await orders.append(numbers(0, 8));
    await syncDeltaToIceberg(folder, { target });
    const before = await catalog.loadTable(table);
    const id = before.schema.fields.find((field) => field.name === 'text').id;
    let updated = await source.renameColumn('text', 'description');
    updated = await updated.addColumns(deltaSchema({ quantity: 'integer' }).fields);
    updated = await updated.delete({ where: (row) => row.id === 1n });
    const options = { target, rebuild: true };
    const preview = await syncDeltaToIceberg(folder, { ...options, dryRun: true });
    const result = await syncDeltaToIceberg(folder, options);
    assert.equal(preview.schemaChanged, true);
    assert.equal(preview.filesAdded, result.filesAdded);
    assert.equal(result.filesAdded, updated.files().length);
    const after = await catalog.loadTable(table);
    assert.equal(after.uuid(), before.uuid());
    assert.equal(after.schema.fields.find((field) => field.name === 'description').id, id);
    assert.deepEqual(await rowsOf(after), await rowsOf(updated));
    assert.deepEqual(await rowsOf(before), await rowsOf(source));
    assert.equal((await syncDeltaToIceberg(folder, { target })).status, 'up-to-date');
    const appended = await updated.append([{ id: 9n, part: 'p1', description: 'new', quantity: 42 }]);
    assert.equal((await syncDeltaToIceberg(folder, { target })).status, 'updated');
    assert.deepEqual(await rowsOf(await catalog.loadTable(table)), await rowsOf(appended));
  }
});

test('a catalog without replacement transactions keeps the existing mirror on preview and rebuild', async (context) => {
  const root = await temporaryFolder(context);
  const { sql } = await startCatalogs(context, root);
  const folder = join(root, 'sales', 'orders');
  const table = { namespace: ['sales'], name: 'orders' };
  const source = await (await newDelta(folder)).append(numbers(0, 6));
  const catalog = {
    loadTable: sql.loadTable.bind(sql),
    registerTable: sql.registerTable.bind(sql),
    createTable: sql.createTable.bind(sql),
    dropTable: context.mock.fn(),
  };
  const target = { catalog, table };
  const original = await syncDeltaToIceberg(folder, { target });
  for (const dryRun of [true, false]) {
    await assert.rejects(
      syncDeltaToIceberg(folder, { target, rebuild: true, dryRun }),
      rejectsWith('UNSUPPORTED_FEATURE', /--target/),
    );
  }
  assert.equal(catalog.dropTable.mock.callCount(), 0);
  const current = await catalog.loadTable(table);
  assert.equal(current.metadataLocation, original.metadataLocation);
  assert.deepEqual(await rowsOf(current), await rowsOf(source));
});

test('new mirrors respect an explicit SQL or REST catalog location', async (context) => {
  const root = await temporaryFolder(context);
  const catalogs = await startCatalogs(context, root);
  for (const name of ['sql', 'rest']) {
    const catalog = catalogs[name];
    const table = { namespace: ['sales'], name: `placed_${name}` };
    const folder = join(root, 'sales', `source_${name}`);
    const location = pathToFileURL(join(root, 'sales', `placed_${name}_mirror`)).href;
    const target = { catalog, table, location };
    const source = await newDelta(folder);
    const first = await syncDeltaToIceberg(folder, { target });
    const mirror = await catalog.loadTable(table);
    assert.equal(mirror.metadata.location, location);
    assert.ok(first.metadataLocation.startsWith(location + '/metadata/'));
    assert.deepEqual(await rowsOf(mirror), await rowsOf(source));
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
  const matched = await runCli(['match', folder, 'sales.orders', '--rest', url, '--json']);
  assert.equal(matched.code, 0, matched.error);
  assert.deepEqual(
    JSON.parse(matched.out),
    (
      await openMirrorPair({
        delta: folder,
        iceberg: { catalog: rest, table: { namespace: ['sales'], name: 'orders' } },
      })
    ).pin,
  );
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

test('SQL and REST catalogs publish Hudi snapshots and resolve competing refreshes', async (t) => {
  const root = await temporaryFolder(t);
  const catalogs = await startCatalogs(t, root);
  for (const name of ['sql', 'rest']) {
    const catalog = catalogs[name];
    const table = { namespace: ['sales'], name: 'hudi_' + name };
    const folder = join(root, 'sales', table.name);
    const target = { catalog, table };
    const source = await createTable(folder, s.struct({ id: s.string(), amount: s.integer() }), {
      type: 'copy-on-write',
      recordKey: 'id',
    });
    const first = await source.upsert([
      { id: 'a', amount: 1 },
      { id: 'b', amount: 3 },
    ]);
    const plan = await syncHudiToIceberg(folder, { target, dryRun: true });
    assert.equal(plan.targetState, 'missing');
    await assert.rejects(access(join(folder, '_iceberg')), { code: 'ENOENT' });
    const created = await syncHudiToIceberg(folder, { target });
    const mirror = await catalog.loadTable(table);
    assert.equal(mirror.metadata.location, pathToFileURL(folder).href);
    assert.ok(created.metadataLocation.includes('/_iceberg/metadata/'));
    assert.equal(mirror.properties()['xtable.source.version'], first.instant);
    assert.equal(mirror.properties()['gc.enabled'], 'false');
    assert.deepEqual(await rowsOf(mirror), await rowsOf(first));
    const updated = await first.upsert([{ id: 'a', amount: 8 }]);
    const latest = await updated.delete({ where: "id = 'b'" });
    const attempts = await Promise.all([
      syncHudiToIceberg(folder, { target }),
      syncHudiToIceberg(folder, { target }),
    ]);
    assert.deepEqual(attempts.map((r) => r.status).sort(), ['up-to-date', 'updated']);
    const current = await catalog.loadTable(table);
    assert.deepEqual(await rowsOf(current), await rowsOf(latest));
    assert.equal(current.properties()['xtable.source.version'], latest.instant);
    assert.equal((await syncHudiToIceberg(folder, { target })).metadataLocation, current.metadataLocation);
    const other = join(root, 'sales', 'another_' + name);
    await createTable(other, s.struct({ id: s.string() }), { type: 'copy-on-write', recordKey: 'id' });
    await assert.rejects(syncHudiToIceberg(other, { target }), { code: 'TARGET_MISMATCH' });
    assert.equal((await catalog.loadTable(table)).metadataLocation, current.metadataLocation);
  }
});

test('a Hudi mirror can use a separate catalog location and protects the source timeline', async (t) => {
  const root = await temporaryFolder(t);
  const { sql: catalog } = await startCatalogs(t, root);
  const table = { namespace: ['sales'], name: 'mirror' };
  const folder = join(root, 'sales', 'source');
  const source = await createTable(folder, s.struct({ id: s.string() }), {
    type: 'copy-on-write',
    recordKey: 'id',
  });
  for (const unsafe of [folder, join(folder, '.hoodie'), join(folder, 'data'), join(folder, '..')]) {
    await assert.rejects(
      syncHudiToIceberg(folder, { target: { catalog, table, location: pathToFileURL(unsafe).href } }),
      { code: 'INVALID_ARGUMENT' },
    );
  }
  const location = pathToFileURL(join(root, 'sales', table.name)).href;
  let reads = 0;
  const target = {
    catalog,
    table,
    get location() {
      return ++reads === 1 ? pathToFileURL(folder).href : location;
    },
  };
  await assert.rejects(syncHudiToIceberg(folder, { target }), { code: 'INVALID_ARGUMENT' });
  assert.equal(reads, 1);
  const result = await syncHudiToIceberg(folder, { target: { catalog, table, location } });
  assert.ok(result.metadataLocation.startsWith(location + '/metadata/'));
  assert.deepEqual(await rowsOf(await catalog.loadTable(table)), await rowsOf(source));
  await source.append([{ id: 'one' }]);
  // This catalog scopes data access to its table location.
  await assert.rejects(syncHudiToIceberg(folder, { target: { catalog, table, location } }), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.equal((await catalog.loadTable(table)).metadataLocation, result.metadataLocation);
});

test('the Hudi CLI previews and publishes a named REST table', async (t) => {
  const root = await temporaryFolder(t);
  const { rest, url } = await startCatalogs(t, root);
  const folder = join(root, 'sales', 'shipments');
  const hudi = await createTable(folder, s.struct({ id: s.string() }), {
    type: 'copy-on-write',
    recordKey: 'id',
  });
  const source = await hudi.append([{ id: 'a' }]);
  const args = ['hudi-to-iceberg', folder, '--rest', url, '--target', 'sales.shipments', '--json'];
  const preview = await runCli([...args, '--dry-run']);
  assert.equal(preview.code, 0, preview.error);
  assert.equal(JSON.parse(preview.out).targetState, 'missing');
  const result = await runCli(args);
  assert.equal(result.code, 0, result.error);
  assert.equal(JSON.parse(result.out).sourceInstant, source.instant);
  const mirror = await rest.loadTable({ namespace: ['sales'], name: 'shipments' });
  assert.deepEqual(await rowsOf(mirror), await rowsOf(source));
});

test('REST catalogs can reserve staging for managed tables and register external mirrors', async (context) => {
  const root = await temporaryFolder(context);
  const { rest: catalog } = await startCatalogs(context, root);
  const table = { namespace: ['sales'], name: 'external' };
  const folder = join(root, 'sales', table.name);
  const current = await (await newDelta(folder)).append(numbers(0, 4));
  const unsupported = Object.assign(new Error('Only managed tables can be staged'), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  context.mock.method(catalog, 'createTransaction', async () => {
    throw unsupported;
  });
  const register = context.mock.method(catalog, 'registerTable');
  const target = { catalog, table };
  const result = await syncDeltaToIceberg(folder, { target });
  assert.equal(result.status, 'created');
  assert.equal(register.mock.callCount(), 1);
  assert.deepEqual(await rowsOf(await catalog.loadTable(table)), await rowsOf(current));
  await current.append(numbers(4, 5));
  assert.equal((await syncDeltaToIceberg(folder, { target })).status, 'updated');
  assert.equal(register.mock.callCount(), 1);
});

test('a REST failure after entering the staged callback never retries as registration', async (context) => {
  const root = await temporaryFolder(context);
  const { rest: catalog } = await startCatalogs(context, root);
  const table = { namespace: ['sales'], name: 'interrupted' };
  const folder = join(root, 'sales', table.name);
  await (await newDelta(folder)).append(numbers(0, 4));
  const unsupported = Object.assign(new Error('Interrupted staged write'), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  context.mock.method(catalog, 'createTransaction', async (_id, _definition, work) => {
    await work({
      get table() {
        throw unsupported;
      },
    });
  });
  const register = context.mock.method(catalog, 'registerTable');
  await assert.rejects(syncDeltaToIceberg(folder, { target: { catalog, table } }), (e) => e === unsupported);
  assert.equal(register.mock.callCount(), 0);
});

test('a saved pin reads one historical metadata file even across many syncs', async (context) => {
  const root = await temporaryFolder(context);
  const { rest: catalog } = await startCatalogs(context, root);
  const table = { namespace: ['sales'], name: 'history' };
  const delta = join(root, 'sales', table.name);
  const reads = [];
  const io = {
    ...localFileIO,
    async read(path, signal) {
      reads.push(path);
      return localFileIO.read(path, signal);
    },
  };
  const iceberg = { catalog, table, io };
  let source = await (await newDelta(delta)).append(numbers(0, 1));
  await syncDeltaToIceberg(delta, { target: iceberg });
  const { pin } = await openMirrorPair({ delta, iceberg });
  for (let i = 1; i < 7; i++) {
    source = await source.append(numbers(i, i + 1));
    await syncDeltaToIceberg(delta, { target: iceberg });
  }
  const head = await catalog.loadTable(table);
  reads.length = 0;
  const replay = await openMirrorPair({ delta, iceberg, pin });
  assert.deepEqual(replay.pin, pin);
  assert.deepEqual(reads, [head.metadataLocation, pin.icebergMetadataLocation]);
  reads.length = 0;
  await assert.rejects(
    openMirrorPair({ delta, iceberg, pin: { ...pin, icebergMetadataLocation: 'file:///elsewhere.json' } }),
    rejectsWith('VERSION_UNAVAILABLE'),
  );
  assert.deepEqual(reads, [head.metadataLocation]);
});
