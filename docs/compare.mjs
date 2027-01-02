import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable } from 'delta-typescript';
import { diffUnordered } from 'lakeflow/diff';
import { openMirrorPair, scanMirrorPair, syncDeltaToIceberg } from 'xtable-typescript';

const delta = await mkdtemp(join(tmpdir(), 'mirror-orders-'));
const iceberg = join(delta, '_iceberg');
try {
  const columns = { id: 'long', day: 'date', amount: 'decimal(38,9)', reading: 'double', note: 'string' };
  const source = await createTable(
    delta,
    {
      type: 'struct',
      fields: Object.entries(columns).map(([name, type]) => ({ name, type, nullable: true, metadata: {} })),
    },
    { deletionVectors: true },
  );
  const order = {
    id: 9007199254740993n,
    day: '1969-12-31',
    amount: '12345678901234567890123456789.987654321',
    reading: 1.25,
    note: 'retail',
  };
  const first = await source.append([
    order,
    { ...order, id: -1n, reading: NaN },
    { ...order, reading: null },
    { ...order, id: 0n },
  ]);
  await syncDeltaToIceberg(delta);
  const { pin } = await openMirrorPair({ delta, iceberg });

  await first.delete({ where: (row) => row.id === 0n });
  await syncDeltaToIceberg(delta);
  for (const [selector, count] of [
    [{ pin }, 4],
    [{}, 3],
  ]) {
    const pair = await openMirrorPair({ delta, iceberg, ...selector });
    const scans = scanMirrorPair(pair, { columns: ['id', 'day', 'amount', 'reading'] });
    const report = await diffUnordered(scans.delta, scans.iceberg, {
      keys: ['id'],
      numericMode: 'float64',
      runRows: 2,
    });
    assert.equal(report.equal, true);
    assert.equal(report.matched, count);
    assert.equal(report.leftDuplicates, 1);
    console.log('Delta version', scans.pin.deltaVersion, 'matched rows', report.matched);
  }
} finally {
  await rm(delta, { recursive: true, force: true });
}
