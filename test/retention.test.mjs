import assert from 'node:assert/strict';
import { readdir, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { openTable } from 'delta-typescript';
import { deltaStore } from '../dist/delta-store.js';
import { maintainLog } from '../dist/iceberg-to-delta/maintenance.js';
import { commitKey } from '../dist/iceberg-to-delta/target.js';
import { syncIcebergToDelta } from '../dist/index.js';
import { newIceberg, numbers, temporaryFolder } from './support/tables.mjs';

const day = 86_400_000;
const orphan = 'deletion_vector_01234567-1234-4321-8765-0123456789ab.bin';
const recent = 'deletion_vector_01234567-1234-4321-8765-0123456789cd.bin';

test('cleanup keeps vectors used by intermediate versions and honors the entire log interval', async (t) => {
  const folder = await temporaryFolder(t);
  const vectors = join(folder, '_xtable');
  let iceberg = await (await newIceberg(folder)).append(numbers(0, 5));
  await syncIcebergToDelta(folder);
  iceberg = await iceberg.deleteWhere({ column: 'id', op: 'eq', value: 1n });
  await syncIcebergToDelta(folder);
  const [historical] = await readdir(vectors);
  await iceberg.deleteWhere({ column: 'id', op: 'eq', value: 2n });
  await syncIcebergToDelta(folder);
  const [current] = (await readdir(vectors)).filter((name) => name !== historical);

  let delta = await (
    await openTable(folder)
  ).setProperties({
    'delta.logRetentionDuration': 'interval 60 days 1 microsecond',
  });
  for (let i = 0; i < 7; i++) {
    delta = await delta.append(numbers(10 + i, 11 + i));
  }
  assert.equal(delta.version, 10n);
  for (const name of [orphan, recent, 'notes.txt']) {
    await writeFile(join(vectors, name), 'unreferenced');
  }
  // A restored vector may have an older timestamp than the commit that first used it.
  const old = new Date(Date.now() - 90 * day);
  await utimes(join(folder, commitKey(0n)), old, old);
  for (const name of await readdir(vectors)) {
    const time = name === recent ? new Date(Date.now() - 45 * day) : old;
    await utimes(join(vectors, name), time, time);
  }
  assert.deepEqual(await maintainLog(deltaStore(folder), delta.version, { concurrency: 2 }), []);
  assert.deepEqual((await readdir(vectors)).sort(), [current, historical, recent, 'notes.txt'].sort());
  const restored = await (await openTable(folder)).atVersion(1n);
  assert.deepEqual(
    (await restored.read()).map(({ id }) => id),
    [0n, 2n, 3n, 4n],
  );
});

test('invalid log retention keeps both log entries and vectors after checkpointing', async () => {
  const work = [];
  const target = {
    storage: { stat() {}, remove() {}, list: async () => [] },
    open: async () => ({
      metadata: { configuration: { 'delta.logRetentionDuration': '5 days extra' } },
      checkpoint: async () => work.push('checkpoint'),
      metadataCleanup: async () => work.push('cleanup'),
      files: () => [],
    }),
  };
  const warnings = await maintainLog(target, 10n, { concurrency: 2 });
  assert.deepEqual(work, ['checkpoint']);
  assert.match(warnings.join(), /delta\.logRetentionDuration/);
});

test('a gap in the retained log leaves all candidate vectors intact', async () => {
  const removed = [];
  const target = {
    storage: {
      stat() {},
      remove: async (key) => removed.push(key),
      list: async () => [{ name: orphan, modifiedAt: 0 }],
      read: async () => {
        throw new Error('missing retained commit');
      },
    },
    open: async () => ({
      metadata: { configuration: {} },
      version: 10n,
      checkpoint: async () => {},
      metadataCleanup: async () => {},
      atTimestamp: async () => ({ version: 8n, files: () => [] }),
      files: () => [],
    }),
  };
  const warnings = await maintainLog(target, 10n, { concurrency: 2 });
  assert.deepEqual(removed, []);
  assert.match(warnings.join(), /missing retained commit/);
});
