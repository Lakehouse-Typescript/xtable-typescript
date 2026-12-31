import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import process from 'node:process';
import { encodeDeletionVector } from 'iceberg-typescript/puffin';
import { localFileIO } from 'iceberg-typescript/storage';
import { writeDeletes } from '../dist/delta-to-iceberg/deletes.js';
import { deletedRows } from '../dist/deletion-vectors.js';
import { readFooter } from '../dist/parquet/footer.js';

const count = 1_000_000;

function* positions(pattern) {
  let position = 0n;
  let seed = 42;
  for (let i = 0; i < count; i++) {
    yield position;
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    position += pattern === 'regular' ? 2n : BigInt(1 + (seed >>> 26));
  }
}

async function benchmark(folder, pattern) {
  const rows = deletedRows(await readFile(join(folder, pattern)), BigInt(count), pattern);
  const path =
    'file:///lakehouse/warehouse/orders/region=eu/2026/part-00000-09df3cab-68d2-48f1-bf17-42fc781d89bd.snappy.parquet';
  const files = [{ path, partition: {}, specId: 0, rows }];
  const writer = { io: localFileIO, formatVersion: 2, folder, concurrency: 1 };
  const times = [];
  let size;
  for (let run = 0; run < 6; run++) {
    global.gc();
    const start = performance.now();
    const [file] = await writeDeletes(files, writer);
    const elapsed = performance.now() - start;
    if (run) {
      times.push(elapsed);
    }
    size = file.fileSize;
    assert.equal(await localFileIO.size(file.path), BigInt(size));
    const footer = await readFooter(
      (offset, length) => localFileIO.readRange(file.path, BigInt(offset), length),
      size,
      file.path,
    );
    assert.equal(footer.rows, rows.count);
    await localFileIO.delete(file.path);
  }
  const median = times.sort((a, b) => a - b)[2];
  const peak = Math.round(process.resourceUsage().maxRSS / 1024);
  console.log(`${pattern}: ${count} deletes, ${median.toFixed(1)} ms, ${peak} MiB peak RSS, ${size} bytes`);
}

// Keep vector construction out of the writer process's peak memory measurement.
if (process.argv[2]) {
  await benchmark(process.argv[2], process.argv[3]);
} else {
  const folder = await mkdtemp(join(tmpdir(), 'xtable-write-positions-'));
  try {
    for (const pattern of ['regular', 'irregular']) {
      await writeFile(join(folder, pattern), encodeDeletionVector(positions(pattern)).bytes);
      execFileSync(process.execPath, ['--expose-gc', import.meta.filename, folder, pattern], {
        stdio: 'inherit',
      });
    }
  } finally {
    await rm(folder, { recursive: true, force: true });
  }
}
