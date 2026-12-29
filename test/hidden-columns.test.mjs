import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable } from 'delta-typescript';
import { encodeParquet } from 'iceberg-typescript/parquet';
import { LocalTable } from 'iceberg-typescript/table';
import { syncDeltaToIceberg as sync } from '../dist/index.js';
import { DeltaStore } from '../dist/delta-store.js';
import {
  assertSameRows,
  deltaSchema,
  icebergSchema,
  rejectsWith,
  temporaryFolder,
} from './support/tables.mjs';

const reservation = 'xtable.target.reserved-field-ids';
const openMirror = (folder) => LocalTable.open(join(folder, '_iceberg'));

async function fixture(t, ids = [2], columnMapping) {
  const folder = await temporaryFolder(t);
  const delta = await createTable(
    folder,
    deltaSchema({ id: 'long' }),
    columnMapping ? { columnMapping } : {},
  );
  const key = delta.schema.fields[0].metadata['delta.columnMapping.physicalName'] ?? 'id';
  const adds = [];
  for (const id of ids) {
    const schema = icebergSchema({ [key]: 'long', retired: 'string' });
    schema.fields[1].id = id;
    const path = 'data-' + id + '.parquet';
    const data = encodeParquet(schema, [{ [key]: BigInt(id), retired: 'prior-' + id }]);
    await writeFile(join(folder, path), data);
    adds.push(
      JSON.stringify({
        add: { path, dataChange: true, size: data.length, modificationTime: 123, partitionValues: {} },
      }),
    );
  }
  await writeFile(join(folder, '_delta_log', '00000000000000000001.json'), adds.join('\n') + '\n');
  return folder;
}

for (const formatVersion of [2, 3]) {
  for (const when of ['existing', 'legacy', 'fresh']) {
    test(
      'v' + formatVersion + ' protects new fields from extra IDs in the ' + when + ' mirror',
      async (t) => {
        const folder = await fixture(t, [2, 3, 8]);
        const run = (opts) => sync(folder, { formatVersion, concurrency: 1, ...opts });
        if (when !== 'fresh') {
          await run();
          if (when === 'legacy') {
            await (await openMirror(folder)).updateProperties({}, [reservation]);
          }
        }
        const data = join(folder, 'data-2.parquet');
        const before = await readFile(data);
        const table = await (
          await openTable(folder)
        ).addColumns(deltaSchema({ added: 'string', fresh: 'string' }).fields);
        const preview = await run({ dryRun: true });
        assert.equal(preview.status, when === 'fresh' ? 'created' : 'updated');
        if (when !== 'fresh') {
          assert.deepEqual(
            (await openMirror(folder)).schema.fields.map((f) => f.name),
            ['id'],
          );
        }
        await run();
        const mirror = await openMirror(folder);
        assert.deepEqual(
          mirror.schema.fields.map((f) => f.id),
          [1, 4, 5],
        );
        await assertSameRows(folder, join(folder, '_iceberg'), 3);
        assert.deepEqual(await readFile(data), before);
        assert.equal((await run()).status, 'up-to-date');
        await table.append([{ id: 9n, added: 'new', fresh: 'next' }]);
        await run();
        await assertSameRows(folder, join(folder, '_iceberg'), 4);
      },
    );
  }
}

test('an incompatible returning field ID preserves the last readable mirror', async (t) => {
  const folder = await fixture(t, [7]);
  await sync(folder);
  const before = await openMirror(folder);
  await (await openTable(folder)).addColumns(deltaSchema({ retired: 'string' }).fields);
  for (const dryRun of [true, false]) {
    await assert.rejects(sync(folder, { dryRun }), rejectsWith('UNREADABLE_FILE', /field ID 7/));
    assert.equal((await openMirror(folder)).metadataLocation, before.metadataLocation);
  }
});

test('a sibling struct holding the same name keeps its verified files after a new column', async (t) => {
  const folder = await temporaryFolder(t);
  const schema = deltaSchema({ id: 'long', detail: deltaSchema({ code: 'string' }) });
  const table = await (await createTable(folder, schema)).append([{ id: 7n, detail: { code: 'nested' } }]);
  await sync(folder);
  const read = t.mock.method(DeltaStore.prototype, 'fileReader');
  await table.addColumns(deltaSchema({ code: 'string' }).fields);
  await sync(folder);
  assert.equal(read.mock.callCount(), 0);
  await assertSameRows(folder, join(folder, '_iceberg'), 1);
});

test('a stale or unreadable set of reserved IDs gets checked once before reuse', async (t) => {
  const folder = await fixture(t);
  await sync(folder);
  const read = t.mock.method(DeltaStore.prototype, 'fileReader');
  for (const marker of ['["0",42]', 'invalid', '["1",null]']) {
    await (await openMirror(folder)).updateProperties({ [reservation]: marker });
    read.mock.resetCalls();
    assert.equal((await sync(folder)).status, 'updated');
    assert.equal(read.mock.callCount(), 1);
    assert.equal((await sync(folder)).status, 'up-to-date');
    assert.equal(read.mock.callCount(), 1);
  }
});

for (const columnMapping of ['name', 'id']) {
  test('a new Delta ' + columnMapping + ' mapping follows the source lookup rule', async (t) => {
    const folder = await fixture(t, [2], columnMapping);
    await sync(folder);
    const table = await (await openTable(folder)).addColumns(deltaSchema({ added: 'string' }).fields);
    await sync(folder);
    await assertSameRows(folder, join(folder, '_iceberg'), 1);
    const mirror = await openMirror(folder);
    assert.equal(mirror.schema.fields[1].id, columnMapping === 'name' ? 3 : 2);
    assert.equal(
      (await Array.fromAsync(mirror.scan()))[0].added,
      columnMapping === 'name' ? null : 'prior-2',
    );
    const expanded = await table.append([{ id: 9n, added: 'current' }]);
    assert.equal(expanded.version, table.version + 1n);
    if (columnMapping === 'name') {
      for (const dryRun of [true, false]) {
        await assert.rejects(sync(folder, { dryRun }), rejectsWith('TARGET_MISMATCH', /field IDs/));
        assert.equal((await openMirror(folder)).metadataLocation, mirror.metadataLocation);
      }
    } else {
      await sync(folder);
      await assertSameRows(folder, join(folder, '_iceberg'), 2);
    }
  });
}
test('returning to the same physical name can reuse a compatible unassigned ID', async (t) => {
  const folder = await fixture(t);
  await sync(folder);
  await (await openTable(folder)).addColumns(deltaSchema({ retired: 'string' }).fields);
  await sync(folder);
  await assertSameRows(folder, join(folder, '_iceberg'), 1);
  assert.equal((await Array.fromAsync((await openMirror(folder)).scan()))[0].retired, 'prior-2');
});
