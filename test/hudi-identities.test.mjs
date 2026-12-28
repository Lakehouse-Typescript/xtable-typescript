import assert from 'node:assert/strict';
import { readdir, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s, MemoryStorage } from 'hudi-typescript';
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import { LocalTable } from 'iceberg-typescript/table';
import { checkHudiIdentities } from '../dist/hudi-identities.js';
import { syncHudiToIceberg } from '../dist/index.js';
import { Bucket } from './support/bucket.mjs';
import { rejectsWith, temporaryFolder } from './support/tables.mjs';

const options = { type: 'copy-on-write', recordKey: 'id' };

test('a fresh mirror protects nullable values stored under an earlier nested name', async (t) => {
  const root = join(await temporaryFolder(t), 'profiles');
  const schema = s.struct({
    id: s.integer(),
    profile: s.struct({ name: s.string().nullable(), city: s.string() }),
  });
  const table = await createTable(root, schema, options);
  const first = await table.append([{ id: 1, profile: { name: 'Ada', city: 'Berlin' } }]);
  const renamed = await first.renameColumn('profile.name', 'label');
  const rows = [{ id: 1, profile: { label: 'Ada', city: 'Berlin' } }];
  assert.deepEqual(await renamed.read(), rows);
  for (const dryRun of [true, false]) {
    await assert.rejects(
      syncHudiToIceberg(root, { dryRun }),
      rejectsWith('UNSUPPORTED_FEATURE', /profile.*name/),
    );
    assert.equal((await readdir(root)).includes('_iceberg'), false);
  }
  await renamed.overwrite(rows);
  assert.equal((await syncHudiToIceberg(root)).status, 'created');
  const mirror = await LocalTable.open(join(root, '_iceberg'));
  assert.deepEqual(await Array.fromAsync(mirror.scan()), rows);
});

test('the commit protects nested values when a copy omits the schema folder', async (t) => {
  const root = join(await temporaryFolder(t), 'profiles');
  const schema = s.struct({
    id: s.integer(),
    profile: s.struct({ name: s.string().nullable(), city: s.string() }),
  });
  const table = await createTable(root, schema, options);
  const first = await table.append([{ id: 1, profile: { name: 'Ada', city: 'Berlin' } }]);
  const renamed = await first.renameColumn('profile.name', 'label');
  const rows = [
    { id: 1, profile: { label: 'Ada', city: 'Berlin' } },
    { id: 2, profile: { label: 'Pat', city: 'Oslo' } },
  ];
  await renamed.append([rows[1]]);
  await rm(join(root, '.hoodie', '.schema'), { recursive: true });
  const copied = await openTable(root);
  assert.deepEqual(
    (await copied.read()).sort((a, b) => a.id - b.id),
    rows,
  );
  for (const dryRun of [true, false]) {
    await assert.rejects(
      syncHudiToIceberg(root, { dryRun }),
      rejectsWith('UNSUPPORTED_FEATURE', /column history/),
    );
    assert.equal((await readdir(root)).includes('_iceberg'), false);
  }
  await copied.overwrite(rows);
  await rm(join(root, '.hoodie', '.schema'), { recursive: true });
  assert.equal((await syncHudiToIceberg(root)).status, 'created');
  const mirror = await LocalTable.open(join(root, '_iceberg'));
  assert.deepEqual(await Array.fromAsync(mirror.scan()), rows);
});

test('a stale history cannot authorize a reused name after a later append', async () => {
  const storage = new MemoryStorage('s3://lake/db/people');
  const schema = s.struct({ id: s.integer(), name: s.string().nullable() });
  const table = await createTable(storage, schema, options);
  const first = await table.append([{ id: 1, name: 'Ada' }]);
  const dropped = await first.dropColumn('name');
  const reused = await dropped.addColumns({ name: s.string().nullable() });
  const last = await reused.append([{ id: 2, name: 'Pat' }]);
  for (const key of storage.keys()) {
    if (key.startsWith('.hoodie/.schema/') && !key.includes(dropped.instant)) {
      await storage.remove(key);
    }
  }
  const copied = await openTable(storage);
  assert.deepEqual(
    (await copied.read()).sort((a, b) => a.id - b.id),
    [
      { id: 1, name: null },
      { id: 2, name: 'Pat' },
    ],
  );
  const current = { path: 'current', instant: last.instant };
  await checkHudiIdentities(copied, storage, [current], reused.instant);
  for (const [files, previous] of [
    [[current, { path: 'old', instant: first.instant }], undefined],
    [[current], first.instant],
  ]) {
    await assert.rejects(
      checkHudiIdentities(copied, storage, files, previous),
      rejectsWith('UNSUPPORTED_FEATURE', /column history/),
    );
  }
});

test('reusing a dropped Hudi name preserves the existing mirror and protects a new catalog target', async (t) => {
  const root = 's3://lake/sales';
  const storage = new MemoryStorage(root + '/db/people');
  const { io, objects } = new Bucket();
  async function exposeFiles() {
    for (const key of storage.keys()) {
      if (key.endsWith('.parquet')) {
        objects.set(storage.location + '/' + key, await storage.read(key));
      }
    }
  }
  const catalog = await SQLiteCatalog.open(':memory:', { name: 'lake', warehouse: root, fileIO: io });
  t.after(() => catalog.close());
  await catalog.createNamespace(['db'], { location: root + '/db' });
  const target = { catalog, table: { namespace: ['db'], name: 'people' }, io };
  const schema = s.struct({ id: s.integer(), name: s.string().nullable() });
  const table = await createTable(storage, schema, options);
  const first = await table.append([{ id: 1, name: 'Ada' }]);
  await exposeFiles();
  const created = await syncHudiToIceberg(storage, { target });
  const dropped = await first.dropColumn('name');
  const reused = await dropped.addColumns({ name: s.string().nullable() });
  assert.deepEqual(await reused.read(), [{ id: 1, name: null }]);
  const fresh = { ...target, table: { namespace: ['db'], name: 'fresh' } };
  const before = [...objects.keys()];
  for (const destination of [target, fresh]) {
    for (const dryRun of [true, false]) {
      await assert.rejects(
        syncHudiToIceberg(storage, { target: destination, dryRun }),
        rejectsWith('UNSUPPORTED_FEATURE', /reused.*name/),
      );
    }
  }
  assert.equal((await catalog.loadTable(target.table)).metadataLocation, created.metadataLocation);
  assert.deepEqual([...objects.keys()], before);
  await reused.overwrite([{ id: 1, name: 'new' }]);
  await exposeFiles();
  await assert.rejects(syncHudiToIceberg(storage, { target }), { code: 'UNSUPPORTED_FEATURE' });
  assert.equal((await syncHudiToIceberg(storage, { target: fresh, dryRun: true })).status, 'created');
});

test('identity history allows nullable additions, including inside collections', async (t) => {
  const root = join(await temporaryFolder(t), 'additions');
  const schema = s.struct({
    id: s.integer(),
    items: s.array(s.struct({ sku: s.string() })),
    tags: s.map(s.string()),
  });
  const table = await createTable(root, schema, { ...options, 'hoodie.schema.on.read.enable': true });
  const first = await table.append([{ id: 1, items: [{ sku: 'abc' }], tags: new Map([['color', 'red']]) }]);
  await syncHudiToIceberg(root);
  const changed = await first.addColumns({ 'items.element.label': s.string().nullable() });
  assert.ok((await readdir(join(root, '.hoodie', '.schema'))).some((name) => name.endsWith('.schemacommit')));
  assert.equal((await syncHudiToIceberg(root)).status, 'updated');
  const mirror = await LocalTable.open(join(root, '_iceberg'));
  assert.deepEqual(await Array.fromAsync(mirror.scan()), await changed.read());
});

test('only completed schema versions at the pinned instant can affect a file', async () => {
  const instant = '9007199254740993';
  const storage = new MemoryStorage('s3://lake/sales/people');
  const table = { instant: '9007199254740996', tableVersion: 6, properties: {} };
  await storage.replace('.hoodie/' + instant + '.commit', Buffer.from('{}'));
  await storage.replace('.hoodie/' + table.instant + '.commit', Buffer.from('{}'));
  const key = '.hoodie/.schema/' + instant + '_9007199254740994.schemacommit';
  const text =
    '{"schemas":[' +
    '{"type":"record","version_id":9007199254740993,"fields":[{"id":9007199254740993,"name":"x","type":"string"}]},' +
    '{"type":"record","version_id":9007199254740992,"fields":[{"id":9007199254740992,"name":"x","type":"string"}]}' +
    ']}';
  await storage.replace(key, Buffer.from(text));
  await storage.replace('.hoodie/.schema/9007199254740998.schemacommit', Buffer.from('future'));
  await storage.replace('.hoodie/.schema/9007199254740995.schemacommit', Buffer.from('uncommitted'));
  await checkHudiIdentities(table, storage, [{ path: 'ok', instant }]);
  await assert.rejects(
    checkHudiIdentities(table, storage, [{ path: 'a_0_9007199254740992.parquet' }]),
    rejectsWith('UNSUPPORTED_FEATURE', /reused/),
  );
});

test('plain legacy tables with many commits need just the pinned schema read', async () => {
  const storage = new MemoryStorage('s3://lake/db/legacy');
  const table = { instant: '100', tableVersion: 6, properties: {} };
  const files = [];
  for (let n = 1; n <= 100; n++) {
    const instant = String(n).padStart(3, '0');
    await storage.replace(
      '.hoodie/' + instant + '.commit',
      Buffer.from('{"extraMetadata":{"schema":"plain"}}'),
    );
    files.push({ path: 'external-' + instant + '.parquet' });
  }
  const reads = [];
  const read = storage.read.bind(storage);
  storage.read = (key, ...args) => {
    reads.push(key);
    return read(key, ...args);
  };
  await checkHudiIdentities(table, storage, files);
  assert.deepEqual(reads, ['.hoodie/100.commit']);
  const latest_schema =
    '{"type":"record","version_id":100,"fields":[{"id":1,"name":"label","type":"string"}]}';
  await storage.replace(
    '.hoodie/100.commit',
    Buffer.from(JSON.stringify({ extraMetadata: { latest_schema } })),
  );
  await assert.rejects(
    checkHudiIdentities(table, storage, [{ path: 'file_0_001.parquet' }]),
    rejectsWith('UNSUPPORTED_FEATURE', /column history/),
  );
  await storage.replace('.hoodie/101.commit', Buffer.alloc(0));
  await storage.replace(
    '.hoodie/102.replacecommit',
    Buffer.from('{"operationType":"CLUSTER","extraMetadata":{"schema":"plain"}}'),
  );
  await storage.replace('.hoodie/103.commit', Buffer.from('future'));
  await assert.rejects(
    checkHudiIdentities({ ...table, instant: '102' }, storage, [{ path: 'file_0_001.parquet' }]),
    rejectsWith('UNSUPPORTED_FEATURE', /column history/),
  );
});
