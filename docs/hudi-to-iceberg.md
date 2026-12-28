# Read a Hudi Copy-on-Write table as Iceberg

XTable writes Iceberg v2 metadata for the live Parquet files of a local Hudi
snapshot. Hudi stays in charge of the files. Run the sync after each completed
write and use the Iceberg table for reads.

## Try a sync

```sh
npm install xtable-typescript hudi-typescript iceberg-typescript
```

Save this as `orders.mjs` and run `node orders.mjs`. It prints `created`,
`updated`, `up-to-date` and the current order.

```js
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, s } from 'hudi-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { syncHudiToIceberg } from 'xtable-typescript';

const root = await mkdtemp(join(tmpdir(), 'orders-'));
try {
  const path = join(root, 'orders');
  const orders = await createTable(path, s.struct({ id: s.string(), amount: s.double() }), {
    type: 'copy-on-write', recordKey: 'id',
  });
  const first = await orders.upsert([{ id: 'A', amount: 12 }]);
  console.log((await syncHudiToIceberg(path)).status);
  const latest = await first.upsert([{ id: 'A', amount: 15 }]);
  console.log((await syncHudiToIceberg(path)).status);
  console.log((await syncHudiToIceberg(path)).status);
  const mirror = await LocalTable.open(join(path, '_iceberg'));
  for await (const order of mirror.scan()) console.log(order);
} finally {
  await rm(root, { recursive: true, force: true });
}
```

## Plan a refresh

Use `{ dryRun: true }` or `--dry-run --json` to see the source instant and
the counts of added and removed files before any metadata is written.
Use `target` or `--target` to put the mirror outside the Hudi directory.
XTable checks ownership and the last synced snapshot before updating it.

The first sync publishes the file list and source instant together. After
an interruption, repeat the sync to pick up the latest completed Hudi write.
When moving a mirror, choose an empty target so the metadata points to the
new directory.

## Choose a source

Use a local Copy-on-Write table with self-contained
Parquet files. The mirror is unpartitioned. Partition values are read from
columns stored in the files. The supported columns are booleans, ints,
longs, floats, doubles, strings, binary, dates, timestamps and decimals
with precision up to 38.

## Add nullable columns

Extend the example above before opening the mirror. Add a nullable top-level
column to Hudi and sync to the same mirror. Existing
columns keep their Iceberg IDs, including when a new field appears between
them. Earlier files read as null for the new field. The sync publishes the
schema, file changes and sync markers in one Iceberg commit.

```js
const expanded = await latest.addColumns({ quantity: s.integer().nullable() });
await expanded.append([{ id: 'B', amount: 7, quantity: 3 }]);
const preview = await syncHudiToIceberg(path, { dryRun: true });
console.log(preview.schemaChanged); // true
await syncHudiToIceberg(path);
```

Use a fresh target for renames, drops, changes to an existing column or a
new required field.

## Retain the data files

XTable uses Hudi's `planBaseFiles()` when available. With Hudi 0.1.0 it
reads the file name and partition metadata columns and checks row counts
against the Parquet footers. Enable Hudi metadata fields for this path.
For Merge-on-Read tables, use Hudi's snapshot reader to include log records.

Keep Hudi's cleaning window long enough to cover sync delays, active readers
and the Iceberg history you want to query. An Iceberg snapshot remains
readable only while Hudi retains its referenced files. Iceberg garbage
collection is disabled for the mirror.
