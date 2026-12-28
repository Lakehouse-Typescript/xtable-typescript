import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, s } from 'hudi-typescript';
import { LocalTable, parseNameMapping } from 'iceberg-typescript/table';
import { syncHudiToIceberg } from '../dist/index.js';
import { temporaryFolder } from './support/tables.mjs';

function ids(table) {
  const result = new Map();
  function visit(fields, parent) {
    for (const entry of fields) {
      const path = parent + entry.names[0];
      result.set(path, entry['field-id']);
      visit(entry.fields ?? [], path + '.');
    }
  }
  visit(parseNameMapping(table.properties()['schema.name-mapping.default']), '');
  return result;
}

test('nested Hudi refresh keeps existing field IDs, files, nullable values and snapshots', async (t) => {
  const root = join(await temporaryFolder(t), 'nested');
  const target = join(root, '_iceberg');
  const schema = s.struct({
    id: s.integer(),
    customer: s.struct({ name: s.string(), tags: s.array(s.string().nullable()).nullable() }).nullable(),
    items: s.array(s.struct({ name: s.string(), price: s.decimal(8, 2) }).nullable()),
    counts: s.map(s.struct({ name: s.string(), total: s.long() }).nullable()),
    part: s.string(),
  });
  const table = await createTable(root, schema, {
    type: 'copy-on-write',
    recordKey: 'id',
    partitionBy: 'part',
  });
  const original = {
    id: 1,
    customer: { name: 'Ada', tags: ['new', null] },
    items: [{ name: 'coffee', price: '12.50' }, null],
    counts: new Map([
      ['west', { name: 'shop', total: 9007199254740993n }],
      ['east', null],
    ]),
    part: 'p1',
  };
  const empty = { id: 2, customer: null, items: [], counts: new Map(), part: 'p1' };
  const first = await table.append([original, empty]);
  const created = await syncHudiToIceberg(root);
  const before = await LocalTable.open(target);
  const oldIds = ids(before);
  for (const path of ['customer.tags.element', 'items.element.price', 'counts.key', 'counts.value.total']) {
    assert.ok(oldIds.has(path), path);
  }
  assert.equal(new Set(oldIds.values()).size, oldIds.size);
  const read = async (table) => (await Array.fromAsync(table.scan())).sort((a, b) => a.id - b.id);
  assert.deepEqual(await read(before), [original, empty]);
  const updated = await first.addColumns({ 'customer.city': s.string().nullable() });
  const next = { ...empty, id: 3, customer: { name: 'Sam', tags: [], city: 'Berlin' }, part: 'p2' };
  await updated.append([next]);
  const preview = await syncHudiToIceberg(root, { dryRun: true });
  assert.equal(preview.schemaChanged, true);
  assert.equal((await LocalTable.open(target)).metadataLocation, created.metadataLocation);
  const result = await syncHudiToIceberg(root);
  assert.deepEqual([result.status, result.filesAdded, result.filesRemoved], ['updated', 1, 0]);
  const after = await LocalTable.open(target);
  const newIds = ids(after);
  for (const [path, id] of oldIds) {
    assert.equal(newIds.get(path), id, path);
  }
  assert.ok(newIds.get('customer.city') > before.metadata['last-column-id']);
  assert.deepEqual(after.spec(), before.spec());
  assert.deepEqual(await read(after), [
    { ...original, customer: { ...original.customer, city: null } },
    empty,
    next,
  ]);
  assert.deepEqual(await read(before), [original, empty]);
  assert.equal((await syncHudiToIceberg(root)).status, 'up-to-date');
});

test('a nested rename leaves the published Hudi mirror intact', async (t) => {
  const root = join(await temporaryFolder(t), 'rename');
  const table = await createTable(
    root,
    s.struct({
      id: s.integer(),
      profile: s.struct({ name: s.string().nullable() }),
    }),
    { type: 'copy-on-write', recordKey: 'id' },
  );
  const row = { id: 1, profile: { name: 'Ada' } };
  const first = await table.append([row]);
  const published = await syncHudiToIceberg(root);
  await first.renameColumn('profile.name', 'label');
  for (const dryRun of [true, false]) {
    await assert.rejects(syncHudiToIceberg(root, { dryRun }), { code: 'UNSUPPORTED_FEATURE' });
  }
  const mirror = await LocalTable.open(join(root, '_iceberg'));
  assert.equal(mirror.metadataLocation, published.metadataLocation);
  assert.deepEqual(await Array.fromAsync(mirror.scan()), [row]);
});
