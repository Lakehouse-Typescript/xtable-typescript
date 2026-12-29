import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { test } from 'node:test';
import { FileStorage, openTable } from 'delta-typescript';
import {
  encodeManifest,
  encodeManifestList,
  readManifest,
  readManifestList,
} from 'iceberg-typescript/manifests';
import { LocalTable } from 'iceberg-typescript/table';
import { syncIcebergToDelta as sync } from '../dist/index.js';
import { assertSameRows, icebergSchema, rejectsWith, temporaryFolder } from './support/tables.mjs';

for (const formatVersion of [2, 3]) {
  for (const [name, siblings] of [
    ['col-3', []],
    ['sku', ['col-4']],
    ['sku', ['col-6', 'COL-6_1', 'col-6_2']],
  ]) {
    test(
      'v' +
        formatVersion +
        ' isolates missing ' +
        name +
        ' from ' +
        siblings.length +
        ' neighboring physical names',
      async (t) => {
        const folder = await temporaryFolder(t);
        const before = Object.fromEntries([...siblings, name].map((key) => [key, 'old-' + key]));
        const schema = icebergSchema({
          id: 'long',
          ...Object.fromEntries(Object.keys(before).map((key) => [key, 'string'])),
        });
        let table = await (
          await LocalTable.create(folder, schema, { formatVersion })
        ).append([{ id: 1n, ...before }]);
        await sync(folder);
        table = await table.updateSchema((s) => s.deleteColumn(name));
        table = await table.updateSchema((s) => s.addColumn(name, 'string'));
        const preview = await sync(folder, { dryRun: true });
        assert.equal(preview.status, 'updated');
        assert.equal((await openTable(folder)).version, 0n);
        await sync(folder);
        const delta = await openTable(folder);
        assert.deepEqual(await delta.read(), [{ id: 1n, ...before, [name]: null }]);
        const physical = delta.schema.fields.map((f) =>
          (f.metadata['delta.columnMapping.physicalName'] ?? f.name).toLowerCase(),
        );
        assert.equal(new Set(physical).size, physical.length);
        assert.equal(
          Object.keys(before).some((n) => n.toLowerCase() === physical.at(-1)),
          false,
        );
        await table.append([{ id: 2n, ...before, [name]: 'new' }]);
        await sync(folder);
        await assertSameRows(folder, folder, 2);
        assert.equal((await sync(folder)).status, 'up-to-date');
      },
    );
  }
  test(
    'v' + formatVersion + ' validates a returning entry before publishing its new row count',
    async (t) => {
      const folder = await temporaryFolder(t);
      const schema = icebergSchema({ id: 'long', name: 'string' });
      const source = await (
        await LocalTable.create(folder, schema, { formatVersion })
      ).append([
        { id: 1n, name: 'one' },
        { id: 2n, name: 'two' },
      ]);
      const [{ file }] = await source.planFiles();
      await sync(folder);
      const removed = await source.rowDelta({ removeDataFiles: [file.path] }, { trustFileMetadata: true });
      const restored = await removed.rowDelta(
        { addDataFiles: [{ ...file, firstRowId: undefined }] },
        { trustFileMetadata: true },
      );
      const snapshot = restored.currentSnapshot();
      const list = new URL(snapshot['manifest-list']);
      const manifests = readManifestList(await readFile(list));
      const current = manifests.find((m) => m.snapshotId === snapshot['snapshot-id'] && m.addedFilesCount);
      const location = new URL(current.path);
      const entries = [...readManifest(await readFile(location), current, restored.spec())];
      // Restore a bad descriptor without changing the physical Parquet data.
      entries[0].file.recordCount = 1n;
      delete entries[0].file.firstRowId;
      const bytes = encodeManifest(
        {
          version: formatVersion,
          schema: restored.schema,
          spec: restored.spec(),
          content: current.content,
          sequenceNumber: snapshot['sequence-number'],
        },
        entries,
      );
      await writeFile(location, bytes);
      current.length = BigInt(bytes.length);
      await writeFile(
        list,
        encodeManifestList(
          formatVersion,
          snapshot['snapshot-id'],
          snapshot['parent-snapshot-id'],
          snapshot['sequence-number'],
          manifests,
          snapshot['first-row-id'],
        ),
      );
      for (const dryRun of [true, false]) {
        await assert.rejects(
          sync(folder, { dryRun }),
          rejectsWith('CORRUPT_DATA', /Expected 1 rows.*found 2/),
        );
        const mirror = await openTable(folder);
        assert.equal(mirror.version, 0n);
        assert.equal(JSON.parse(mirror.files()[0].stats).numRecords, 2);
      }
    },
  );
}

test('reconsidering a name mapping reads each newly appended Parquet footer just once', async (t) => {
  const folder = await temporaryFolder(t);
  let table = await (
    await LocalTable.create(folder, icebergSchema({ id: 'long', sku: 'string' }))
  ).append([{ id: 1n, sku: 'old' }]);
  table = await table.updateSchema((s) => s.renameColumn('sku', 'item'));
  await sync(folder);
  for (let i = 2; i <= 5; i++) {
    table = await table.append([{ id: BigInt(i), item: 'item' + i }]);
  }
  const storage = new FileStorage(folder);
  const read = storage.read.bind(storage);
  const calls = new Map();
  t.mock.method(storage, 'read', async (key, ...args) => {
    if (key.endsWith('.parquet')) {
      calls.set(key, (calls.get(key) ?? 0) + 1);
    }
    return read(key, ...args);
  });
  const target = { storage, location: folder };
  await sync(folder, { target });
  assert.deepEqual([...calls.values()], [1, 1, 1, 1, 1]);
  await assertSameRows(folder, folder, 5);
});
