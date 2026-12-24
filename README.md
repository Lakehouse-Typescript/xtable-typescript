# xtable-typescript

[![CI](https://github.com/Lakehouse-Typescript/xtable-typescript/actions/workflows/ci.yml/badge.svg)](https://github.com/Lakehouse-Typescript/xtable-typescript/actions/workflows/ci.yml)

Read one lake table as both Delta Lake and Apache Iceberg. `xtable-typescript`
writes the metadata of the other format next to your table and leaves the
Parquet data files where they are. Row deletes come along, so both formats
return the same rows.

[Quick start](#install-and-start) · [Guides](#guides) · [Development](#development) · [License](LICENSE)

## Install and start

Use Node.js 22.15 or later:

```sh
npm install xtable-typescript
```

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
StaticTable.from_metadata("file:///lake/orders/_iceberg/metadata/v2.metadata.json")
```

The other direction writes a Delta log into the folder of the Iceberg table:

```ts
import { syncIcebergToDelta } from 'xtable-typescript';

const result = await syncIcebergToDelta('/lake/events');
console.log(result.status, result.version, result.filesAdded);
```

Each sync publishes one complete version, also when several syncs run at the same
time.

## What a sync carries over

| | Delta to Iceberg | Iceberg to Delta |
| --- | --- | --- |
| Row deletes | Deletion vectors become Iceberg v3 deletion vectors or v2 position deletes | Deletion vectors, position deletes and equality deletes become Delta deletion vectors |
| Columns | Added, dropped, renamed, reordered and widened columns, with column mapping | The same, with column mapping when the files need it |
| Partitions | Partition columns become identity partitions | Identity partitions become partition columns, and file statistics cover the other transforms |
| Statistics | Minimum, maximum and null counts, for file skipping | Minimum, maximum and null counts, for file skipping |
| History | Each sync adds a snapshot, kept as long as Delta keeps its files | Each sync adds a version, with a checkpoint every ten versions |

Every file is checked before the table is published. When the two formats would
read a column differently, the sync stops with an error that names the file and
the column.

## Guides

- [Delta to Iceberg](docs/delta-to-iceberg.md): format versions, history and
  the checks of each file.
- [Iceberg to Delta](docs/iceberg-to-delta.md): column mapping, partitions and
  table maintenance.
- [Catalogs and object storage](docs/catalogs-and-storage.md): REST and SQL
  catalogs, S3 and other stores.
- [Command line](docs/command-line.md): options, environment variables and
  scheduled runs.
- [Errors and warnings](docs/errors.md): what each code means and what to do.

## Development

Run the standard checks with `npm test`, `npm run lint`,
`npm run format:check` and `npm run check:package`.
