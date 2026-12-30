import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { FileStorage, openTable } from 'delta-typescript';
import { syncIcebergToDelta } from '../dist/index.js';
import { newIceberg, numbers } from '../test/support/tables.mjs';

const files = 10;
const rows = 100_000;
const concurrency = 4;

async function median(run, check) {
  const times = [];
  for (let i = 0; i < 10; i++) {
    const start = performance.now();
    const result = await run(i);
    const ms = performance.now() - start;
    await check(result, i);
    if (i >= 3) {
      times.push(ms);
    }
  }
  return times.sort((a, b) => a - b)[3].toFixed(2);
}

async function benchmark(root, stride) {
  const path = join(root, 'source-' + stride);
  let table = await newIceberg(path, { formatVersion: 2 });
  for (let i = 0; i < files; i++) {
    table = await table.append(numbers(i * rows, (i + 1) * rows));
  }
  await syncIcebergToDelta(path);
  const tasks = await table.planFiles();
  assert.equal(tasks.length, files);
  const deletes = tasks.flatMap(({ file }) =>
    Array.from({ length: rows / stride }, (_, i) => ({ path: file.path, position: BigInt(i * stride) })),
  );
  table = await table.deletePositions(deletes);
  const paths = (await table.planFiles()).flatMap(({ deletes }) => deletes.map(({ file }) => file.path));
  assert.equal(new Set(paths).size, 1);

  const target = (i) => join(root, `delta-${stride}-${i}`);
  const publish = await median(
    (i) => syncIcebergToDelta(path, { target: target(i), concurrency }),
    async (result, i) => {
      assert.equal(result.filesAdded, files);
      const delta = await openTable(new FileStorage(target(i), { allowExternalFiles: true }));
      const count = delta.files().reduce((sum, file) => sum + Number(file.deletionVector.cardinality), 0);
      assert.equal(count, deletes.length);
    },
  );
  const preview = await median(
    () => syncIcebergToDelta(path, { dryRun: true, concurrency }),
    (result) => assert.equal(result.deletesUpdated, files),
  );
  console.log(
    `${files * rows} rows, ${deletes.length} deletes, publish ${publish} ms, preview ${preview} ms`,
  );
}

const root = await mkdtemp(join(tmpdir(), 'xtable-positions-'));
try {
  await benchmark(root, 1000);
  await benchmark(root, 2);
} finally {
  await rm(root, { recursive: true, force: true });
}
