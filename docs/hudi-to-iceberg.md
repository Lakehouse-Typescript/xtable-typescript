# Read a Hudi Copy-on-Write table as Iceberg

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

[Try a sync](#try-a-sync) · [Plan a refresh](#plan-a-refresh) · [Publish the previewed commit](#publish-the-previewed-commit) · [Publish to an Iceberg catalog](#publish-to-an-iceberg-catalog) · [Choose a source](#choose-a-source) · [Preserve identity partitions](#preserve-identity-partitions) · [Add nullable columns](#add-nullable-columns) · [Retain the data files](#retain-the-data-files)

XTable writes Iceberg v2 metadata for the live Parquet files of a Hudi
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

## Publish the previewed commit

Pass the preview's `sourceInstant` back to publish the same completed Hudi commit.
This keeps the selection stable when another writer finishes during review.

```ts
const plan = await syncHudiToIceberg(path, { dryRun: true });
if (plan.sourceInstant !== undefined) {
  await syncHudiToIceberg(path, { sourceInstant: plan.sourceInstant });
}
```

The CLI accepts the same string of digits through `--hudi-instant`. Retain the
commit and its data files through publication. Choose an instant in the retained history.
The sync reports `VERSION_UNAVAILABLE` for an inaccessible instant. Use a separate `target` for an older view when the active
mirror has already moved ahead. Omit `sourceInstant` to refresh to the latest commit.

## Publish to an Iceberg catalog

For a local Hudi table, pass a SQLite, PostgreSQL or REST catalog and
an existing namespace. The catalog location defaults to the Hudi root, with
Iceberg metadata in `_iceberg/metadata`. This keeps the shared Parquet files
inside the location that the catalog grants readers access to.

```ts
const table = { namespace: ['sales'], name: 'orders' };
await syncHudiToIceberg('/lake/sales/orders', { target: { catalog, table } });
```

For object storage, pass a Hudi reader rooted at the table URI and the
matching Iceberg file adapter. This example uses the S3 and REST clients
from [Catalogs and storage](catalogs-and-storage.md#delta-on-s3-to-an-iceberg-rest-catalog).

```ts
import { S3Storage } from 'hudi-typescript/s3';
import { syncHudiToIceberg } from 'xtable-typescript';

const orders = new S3Storage('s3://lake/sales/orders', { region: 'us-east-1' });
const target = { catalog, table: { namespace: ['sales'], name: 'orders' }, io };
const plan = await syncHudiToIceberg(orders, { target, dryRun: true });
console.log(plan.sourceInstant, plan.filesAdded, plan.filesRemoved);
await syncHudiToIceberg(orders, { target });
```

Keep the reader and `io` pointed at the same objects. XTable reads Parquet
footers and partition columns through the Hudi adapter and records the
original object keys in Iceberg. Each refresh publishes the file changes
and Hudi instant together.

## Choose a source

Use a Copy-on-Write table with self-contained Parquet files. Combine structs,
arrays and string-keyed maps with booleans, ints, longs, floats, doubles,
strings, binary, dates, timestamps and decimals with precision up to 38.
The mirror preserves null collections, empty collections and nullable
elements and values separately. For arrays containing arrays or maps, use an
Iceberg build with recursive Parquet name mapping for both the sync and
subsequent reads.

For example, keep each customer's name, tags and settings together.

```js
const schema = s.struct({
  id: s.string(),
  customer: s.struct({
    name: s.string(),
    tags: s.array(s.string().nullable()),
    settings: s.map(s.string().nullable()),
  }).nullable(),
});
```

Iceberg assigns distinct IDs to the fields of each struct and to each list
element, map key and map value. To add a city to this schema, call
`await customers.addColumns({ 'customer.city': s.string().nullable() })`
on the current Hudi table, then sync again. Existing names, tags and settings
keep their IDs. Earlier customer records read with a null city.

## Preserve identity partitions

A delete can leave a zero-row Hudi base file. XTable validates its footer and
publishes the files containing rows. The mirror keeps its partition layout
when a city loses its last record and when later writes bring it back.

A new mirror uses Iceberg identity partitions for compatible Hudi keys in
their original order. Iceberg can then skip files when a query filters on a
partition column. Preview the keys for a table partitioned by `region` and
inspect the files that match a filter.

```ts
const plan = await syncHudiToIceberg(path, { dryRun: true });
console.log(plan.partitionBy, plan.warnings); // ['region'], []
await syncHudiToIceberg(path);
const mirror = await LocalTable.open(join(path, '_iceberg'));
const where = { column: 'region', op: 'eq', value: 'West' } as const;
for (const { file } of await mirror.planFiles({ where })) {
  console.log(file.partition, file.path);
}
```

XTable verifies each new file's typed partition columns and reuses the
values for retained files. This preserves exact integers, dates, nulls,
and strings with escaped path characters. A compatible key has one value
per file. For example, when Hudi stores null and an empty string in the
same file, the mirror keeps that column as data and uses the remaining
compatible keys for pruning. For custom generators, declare identity
keys with `:SIMPLE`. Transformed keys such as `:TIMESTAMP` stay as data.
The preview and the sync result list the selected keys in `partitionBy`
and describe skipped keys in `warnings`.

Refreshes keep the original Iceberg layout, including earlier unpartitioned
mirrors. Choose a fresh target to adopt a new layout. If an incoming file
spans values of a pinned identity key, the sync leaves the current mirror
intact and directs you to create a new target.

## Add nullable columns

Extend the example above before opening the mirror. Add a nullable column at the top level
or inside a struct in Hudi and sync to the same mirror. Existing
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
new required field. For a rename or a reused name, first rewrite the affected
Hudi files with the current schema. XTable checks the column IDs in completed
Hudi schema history during preview and publication. This keeps each name
linked to the same column across every file in the mirror.

When copying an evolved Hudi table, include `.hoodie/.schema` alongside
the timeline. If a commit records newer column IDs than the available
history, restore the history or rewrite the affected files with the
current schema and start a fresh mirror.

## Retain the data files

XTable uses Hudi's `planBaseFiles()` when available. With Hudi 0.1.0 it
reads the file name and partition metadata columns and checks row counts
against the Parquet footers. Enable Hudi metadata fields for this path.
For Merge-on-Read tables, use Hudi's snapshot reader to include log records.

Keep Hudi's cleaning window long enough to cover sync delays, active readers
and the Iceberg history you want to query. An Iceberg snapshot remains
readable only while Hudi retains its referenced files. Iceberg garbage
collection is disabled for the mirror.
