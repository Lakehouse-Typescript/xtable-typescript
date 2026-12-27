# XTable TypeScript — Share tables across Iceberg, Delta, and Hudi

Sync Apache Hudi Copy-on-Write and Delta Lake tables to Apache Iceberg, or Iceberg to Delta Lake, with TypeScript. Write the target format’s metadata alongside the original table and keep the Parquet files in place. Row deletes carry over so both formats return the same rows.

[![CI](https://github.com/Lakehouse-Typescript/xtable-typescript/actions/workflows/ci.yml/badge.svg)](https://github.com/Lakehouse-Typescript/xtable-typescript/actions/workflows/ci.yml)

Node.js 22.15.0+ · [`xtable-typescript` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#install-and-start) · [TypeScript API](#use-the-typescript-api) · [Resume a sync](#resume-an-interrupted-sync) · [Features](https://github.com/Lakehouse-Typescript/xtable-typescript/blob/main/FEATURES.md) · [Guides](#guides) · [Development](#development) · [License](LICENSE)

## Install and start

The installed command is `xtable`. Its aliases are `xtable-ts` and `xtable-typescript`.

Use Node.js 22.15 or later:

```sh
npm install xtable-typescript
```

### Try it with sample data

For an existing table, use the CLI. To follow the example below, add the
Delta writer and Iceberg reader alongside XTable. All three packages run
locally against one temporary directory.

```sh
npm install delta-typescript iceberg-typescript
```

Save `mirror.mjs` and run `node mirror.mjs`. It prints `created`, `42n`, and
`up-to-date`. The first sync creates Iceberg metadata in `_iceberg` and
the scan requests only `id` from the shared Parquet file. Add `region` to
`columns` to read both fields. The second sync sees
the same Delta version, so it can reuse the mirror. The example removes the
temporary directory at the end.

```js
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
```

[Add Spark to the example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/delta-spark-iceberg.md) to filter the Delta rows before the sync.

### Read a Hudi snapshot through Iceberg

Add Hudi to a project that uses XTable. The Delta and Iceberg commands work with the base install.

```sh
npm install hudi-typescript
npx xtable hudi-to-iceberg /lake/orders --dry-run
npx xtable hudi-to-iceberg /lake/orders
```

This creates an Iceberg v2 mirror in `/lake/orders/_iceberg` that references
the live Parquet files. Rerun the command after a Hudi commit to pick up
upserts and deletes. [Try the local example and review file retention](docs/hudi-to-iceberg.md).

### Sync an existing table

Replace the sample paths below with your table folders. Choose one source
format for each table and run its command after each new write.

Make a Delta table readable as Iceberg:

```sh
npx xtable delta-to-iceberg /lake/orders
```

```text
Created, 12 files added
```

Make an Iceberg table readable as Delta:

```sh
npx xtable iceberg-to-delta /lake/events
```

Run the same command again after new writes. It brings over what changed since
the last run, and prints `Up to date` when there is nothing to do.

For portable local mirrors, choose names such as `events/part-001.parquet`.
XTable checks file and folder names before writing. Rename paths containing
`#`, `?`, tabs or line breaks so Iceberg readers interpret them consistently.

When a local Iceberg directory and its declared location differ, pass
`{ target: deltaFolder }` to `syncIcebergToDelta`. A directory copy may
still point to files in the original table.

## Use the TypeScript API

```ts
import { syncDeltaToIceberg } from 'xtable-typescript';

const result = await syncDeltaToIceberg('/lake/orders');
console.log(result.status, result.metadataLocation);
```

The Iceberg table is in `/lake/orders/_iceberg`. Open it with any Iceberg
engine:

```python
# Spark
spark.read.format("iceberg").load("/lake/orders/_iceberg")

# PyIceberg, with result.metadataLocation
from pyiceberg.table import StaticTable
StaticTable.from_metadata("file:///lake/orders/_iceberg/metadata/v1.metadata.json")
```

The other direction writes a Delta log into the folder of the Iceberg table:

```ts
import { syncIcebergToDelta } from 'xtable-typescript';

const result = await syncIcebergToDelta('/lake/events');
console.log(result.status, result.version, result.filesAdded);
```

Readers see the previous version until the new data files, deletes and schema
are ready. A sync publishes them together in one commit.

## What a sync carries over

| | Delta to Iceberg | Iceberg to Delta |
| --- | --- | --- |
| Row deletes | Deletion vectors become Iceberg v3 deletion vectors or v2 position deletes | Deletion vectors, position deletes and equality deletes become Delta deletion vectors |
| Columns | Added, dropped, renamed, reordered and widened columns, with column mapping | The same, with column mapping when the files need it |
| Partitions | Partition columns become identity partitions | Identity partitions become partition columns, and file statistics cover the other transforms |
| Statistics | Minimum, maximum and null counts, for file skipping | Minimum, maximum and null counts, for file skipping |
| History | Each sync adds a snapshot, kept as long as Delta keeps its files | Each sync adds a version, with a checkpoint every ten versions |

The first sync checks every data file. Later syncs reuse earlier checks where
the layout still matches. An error identifies the file and column when the
formats would read them differently.

## Guides

- [Delta to Iceberg](docs/delta-to-iceberg.md): format versions, history and
  the checks of each file.
- [Hudi to Iceberg](docs/hudi-to-iceberg.md) covers local Copy-on-Write tables,
  upserts and file retention.
- [Iceberg to Delta](docs/iceberg-to-delta.md): column mapping, partitions and
  table maintenance.
- [Catalogs and object storage](docs/catalogs-and-storage.md): REST and SQL
  catalogs, S3 and other stores.
- [Command line](docs/command-line.md): options, environment variables and
  scheduled runs.
- [Errors and warnings](docs/errors.md): what each code means and what to do.

## Distinguish a preview from a completed sync

All three sync functions return a result tagged with `dryRun`.

With `dryRun: true`,
TypeScript infers `HudiToIcebergPreview`, `DeltaToIcebergPreview` or `IcebergToDeltaPreview`.
The status and counts describe proposed changes. Target versions describe
the existing table and can be `undefined` for a planned creation.

`concurrency` bounds parallel file reads (16 by default). Aborting stops
pending work at the next cancellation check.

## Inspect the target before applying a preview

With `dryRun: true`, `targetState` describes the table before synchronization. The `missing` case plans creation. The `existing` case provides `metadataLocation` for Iceberg or `version` for Delta, even when a rebuild plans to replace that table. Use `status` to see the proposed action.

## Resume an interrupted sync

Run the same sync with `--dry-run --json` to see what remains. A regular sync
reads the last published version and applies the remaining changes. If the
commit succeeded before the interruption, the retry reports `up-to-date`
when the source is unchanged. Files staged before an interruption can remain
on disk.

Use `--rebuild` for an intentional replacement. The current mirror stays
readable while the replacement is prepared. For damaged metadata, choose a
fresh `--target` and verify the rows before switching readers.

## Narrow caught errors

Import `isXTableError` from `xtable-typescript` or `xtable-typescript/errors`
to narrow a caught value. `isXTableError(error, 'TARGET_CHANGED')` checks the
class and the exact `code`. Pass several values to handle a group, or just the
error to match the whole class. Use `getXTableErrorCode` for errors from
another bundle.

## Development

Run the standard checks with `npm test`, `npm run lint`,
`npm run format:check` and `npm run check:package`.

The optional interoperability check interrupts CLI processes during writes.
PyIceberg and delta-rs then read the published rows before and after retry.
Run it locally from the repository with a Python environment of your choice.

```sh
python3 -m venv /tmp/xtable-interop
/tmp/xtable-interop/bin/python -m pip install 'pyiceberg[pyarrow]>=0.12' 'deltalake>=1.7' pyroaring
PYTHON=/tmp/xtable-interop/bin/python npm run check:interop
```

### Trace column names across schema changes

The mapping fixtures keep a dropped column’s name until another column uses
it. Columns found only in a file receive IDs outside the table’s active
range.

```sh
npm run build
node --test test/name-mapping.test.mjs
```

[lh-pkg]: https://www.npmjs.com/package/xtable-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
