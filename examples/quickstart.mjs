import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { syncDeltaToIceberg } from 'xtable-typescript';

const path = await mkdtemp(join(tmpdir(), 'xtable-'));
try {
  const orders = await createTable(path, s.struct({ id: s.long(), region: s.string() }));
  await orders.append([{ id: 42n, region: 'EU' }]);
  console.log((await syncDeltaToIceberg(path)).status);
  const mirror = await LocalTable.open(join(path, '_iceberg'));
  for await (const row of mirror.scan({ columns: ['id'] })) console.log(row.id);
  console.log((await syncDeltaToIceberg(path)).status);
} finally {
  await rm(path, { recursive: true, force: true });
}
