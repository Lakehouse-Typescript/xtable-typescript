import assert from 'node:assert/strict';
import { readdir, stat, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, s } from 'hudi-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { writeParquet } from 'parquet-typescript';
import { hudiFiles } from '../dist/hudi-files.js';
import { planHudiSchema } from '../dist/hudi-schema.js';
import { syncHudiToIceberg } from '../dist/index.js';
import { runCli, temporaryFolder } from './support/tables.mjs';

async function trips(t) {
  const path = join(await temporaryFolder(t), 'trips');
  const table = await createTable(
    path,
    s.struct({ city: s.string(), trip: s.long(), fare: s.integer(), revision: s.integer() }),
    { type: 'copy-on-write', recordKey: ['city', 'trip'], partitionBy: 'city', orderingFields: 'revision' },
  );
  const row = { city: '東京', trip: 9007199254740993n, fare: 119, revision: 1 };
  const first = await table.upsert([row]);
  return { path, first, row, target: join(path, '_iceberg') };
}

test('a Hudi preview pins the files and schema while newer commits arrive', async (t) => {
  const { path, first, row, target } = await trips(t);
  const preview = await syncHudiToIceberg(path, { dryRun: true });
  assert.equal(preview.sourceInstant, first.instant);
  const evolved = await first.addColumns({ dock: s.string().nullable() });
  const next = { ...row, fare: 140, revision: 3, dock: 'central' };
  const latest = await evolved.upsert([next]);
  const options = { sourceInstant: preview.sourceInstant };
  const publication = syncHudiToIceberg(path, options);
  options.sourceInstant = latest.instant;
  const result = await publication;
  assert.equal(result.sourceInstant, first.instant);
  const previous = await LocalTable.open(target);
  assert.deepEqual(await Array.fromAsync(previous.scan()), [row]);
  const again = await syncHudiToIceberg(path, { sourceInstant: first.instant });
  assert.equal(again.status, 'up-to-date');
  assert.equal(again.metadataLocation, result.metadataLocation);
  const fresh = await syncHudiToIceberg(path);
  assert.equal(fresh.sourceInstant, latest.instant);
  assert.equal(fresh.schemaChanged, true);
  assert.deepEqual(await Array.fromAsync((await LocalTable.open(target)).scan()), [next]);
  assert.deepEqual(await Array.fromAsync(previous.scan()), [row]);
  await assert.rejects(syncHudiToIceberg(path, { sourceInstant: first.instant }), {
    code: 'TARGET_MISMATCH',
  });
  assert.equal((await LocalTable.open(target)).metadataLocation, fresh.metadataLocation);
});

test('a missing exact instant never selects a nearby commit or publishes a mirror', async (t) => {
  const { path, first } = await trips(t);
  const before = await readdir(path, { recursive: true });
  for (const dryRun of [false, true]) {
    for (const sourceInstant of ['', ' 001', '01x', 1, null, '2026-01-01T00:00:00Z']) {
      await assert.rejects(syncHudiToIceberg(path, { sourceInstant, dryRun }), { code: 'INVALID_ARGUMENT' });
    }
    for (const sourceInstant of ['00000000000000000', String(BigInt(first.instant) + 1n)]) {
      await assert.rejects(syncHudiToIceberg(path, { sourceInstant, dryRun }), {
        code: 'VERSION_UNAVAILABLE',
      });
    }
  }
  assert.deepEqual(await readdir(path, { recursive: true }), before);
});

test('the CLI accepts the preview instant only for Hudi', async (t) => {
  const { path, first, row } = await trips(t);
  await first.upsert([{ ...row, revision: 2, fare: 114 }]);
  const cli = ['--hudi-instant', first.instant, '--json'];
  const previous = await runCli(['hudi-to-iceberg', path, '--dry-run', ...cli]);
  assert.equal(previous.code, 0, previous.error);
  assert.equal(JSON.parse(previous.out).sourceInstant, first.instant);
  const other = await runCli(['delta-to-iceberg', path, ...cli]);
  assert.equal(other.code, 1);
  assert.match(other.error, /INVALID_ARGUMENT: --hudi-instant/);
});

test('a partition that loses its last row leaves the mirror and can return later', async (t) => {
  const { path, first, row, target } = await trips(t);
  await syncHudiToIceberg(path);
  const original = await LocalTable.open(target);
  const empty = await first.delete({ keys: [row] });
  const plan = await syncHudiToIceberg(path, { dryRun: true });
  assert.deepEqual([plan.filesRemoved, plan.filesAdded, plan.partitionBy], [1, 0, ['city']]);
  await empty.upsert([{ ...row, revision: 3 }]);
  const removed = await syncHudiToIceberg(path, { sourceInstant: plan.sourceInstant });
  assert.equal(removed.sourceInstant, empty.instant);
  const cleared = await LocalTable.open(target);
  assert.deepEqual(await cleared.planFiles(), []);
  assert.deepEqual(await Array.fromAsync(cleared.scan()), []);
  assert.deepEqual(cleared.spec(), original.spec());
  await syncHudiToIceberg(path);
  const latest = await LocalTable.open(target);
  assert.deepEqual(await Array.fromAsync(latest.scan()), [{ ...row, revision: 3 }]);
  assert.deepEqual(await Array.fromAsync(original.scan()), [row]);
});

test('a live file replaced in place by an equally sized empty file still fails validation', async (t) => {
  const { path, first, target } = await trips(t);
  await syncHudiToIceberg(path);
  const mirror = await LocalTable.open(target);
  const name = (await readdir(path, { recursive: true })).find((file) => file.endsWith('.parquet'));
  const file = join(path, name);
  const { size } = await stat(file);
  const empty = writeParquet([{ name: 'city', type: 'string' }], []);
  await writeFile(
    file,
    Buffer.concat([empty.subarray(0, 4), Buffer.alloc(size - empty.length), empty.subarray(4)]),
  );
  // Older Hudi releases expose only row scans, so provide the same base-file plan on both versions.
  const snapshot = Object.assign(first, {
    planBaseFiles: async () => [{ path: name, size, instant: first.instant }],
  });
  await assert.rejects(hudiFiles(snapshot, path, planHudiSchema(first, mirror), mirror, 1), {
    code: 'UNREADABLE_FILE',
    message: /changed a data file in place/,
  });
});
