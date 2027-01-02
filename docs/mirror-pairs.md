# Read one publication through Delta and Iceberg

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

A sales report starts while a new order lands in Delta. The Iceberg mirror still
shows yesterday’s close. Use `openMirrorPair` to read that close in both formats.
The same call works when Iceberg owns the data and Delta is its mirror.

```ts
import { openMirrorPair } from 'xtable-typescript';
import { readFile, writeFile } from 'node:fs/promises';

const tables = { delta: '/lake/orders', iceberg: '/lake/orders/_iceberg' };
const close = await openMirrorPair(tables);
await writeFile('close.json', JSON.stringify(close.pin));

// A later process can open the same rows and column names after another sync.
const pin = JSON.parse(await readFile('close.json', 'utf8'));
const replay = await openMirrorPair({ ...tables, pin });
for await (const row of replay.delta.scan()) console.log(row);
for await (const row of replay.iceberg.scan()) console.log(row);
```

## Choose a publication

| Input | Result |
| --- | --- |
| `{ delta, iceberg }` | The mirror’s latest published view, even while the source has newer commits |
| `{ delta, iceberg, deltaVersion: 7n }` | The published pair for Delta version 7 in either sync direction |
| `{ delta, iceberg, pin }` | The same table identities, Delta version, Iceberg metadata file, snapshot and schema as the saved pair |

Use a safe integer or bigint for `deltaVersion`. Pass `signal` for cancellation.
The two locations accept the [same storage and catalog adapters](catalogs-and-storage.md)
as sync. For a local Iceberg table with the Delta log in its root, give both
options the same path.

A schema edit can keep the same Iceberg snapshot ID. The receipt records the
metadata file as well, so an earlier report keeps the original field names.
The two 64-bit selectors use decimal strings in JSON. An empty Iceberg table
uses `null` for its snapshot. Keep the receipt with your job records and give
readers access to both tables.

## Replay from the command line

```sh
xtable match /lake/orders /lake/orders/_iceberg --json > close.json
xtable match /lake/orders /lake/orders/_iceberg --pin close.json
xtable match /lake/orders sales.orders --rest http://localhost:8181 --delta-version 7
```

## Set a retention window

Keep the Delta log, Iceberg metadata history, snapshots and shared data and
delete files for the lifetime of the report. A pin identifies a publication.
Storage and catalog retention settings control its lifetime. Opening the pair
checks the publication metadata. Each scan reads the data and delete files.

A saved pin looks up its file in the current Iceberg metadata log and reads
at most one historical metadata file. Selecting by version can walk the log
from newest to oldest. New Iceberg-to-Delta syncs record a metadata locator
that survives Delta checkpoints. Earlier syncs use the newest retained revision
with a matching snapshot and layout, so properties may reflect later edits.

Handle `VERSION_UNAVAILABLE` by choosing a retained publication or publishing
a fresh one. Use [the error guide](errors.md) to distinguish a replacement
table or independent write from expired history.

## Compare the published rows

Use `scanMirrorPair` to read the same columns from the two readers. Each
stream starts on demand. The Delta stream converts calendar dates to epoch
days and binary UUIDs to canonical text using the Iceberg schema, including
inside structs, lists and maps. Ordinary strings and binary values keep their
types. The original readers keep their native representations.

```ts
import { openMirrorPair, scanMirrorPair } from 'xtable-typescript';
import { diffUnordered } from 'lakeflow/diff';

const pair = await openMirrorPair({ delta: '/lake/orders', iceberg: '/lake/orders/_iceberg' });
const scans = scanMirrorPair(pair, { columns: ['id', 'day', 'amount'] });
const report = await diffUnordered(scans.delta, scans.iceberg, {
  keys: ['id'], numericMode: 'float64', runRows: 8192,
});
console.log(scans.pin, report.equal, report.matched, report.samples);
```

Include each key in the top-level projection. TypeScript infers the selected
field names on both streams. For a reusable projection, declare the column
list `as const`. Omit `columns` for the full row. For cancellation, pass the
same `signal` to both calls. The comparison counts every duplicate and uses
temporary sorted runs when needed. Set
`maxGroupRows` to the largest expected number of rows per key on either side.

Run [the comparison example](compare.mjs) with `xtable-typescript`,
`delta-typescript`, `iceberg-typescript` and `lakeflow` installed together.
It compares two retained publications across a delete, including a repeated
64-bit key, a pre-epoch date, exact decimal amounts and a floating-point NaN.
