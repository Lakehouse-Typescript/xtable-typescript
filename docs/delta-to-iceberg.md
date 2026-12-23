# Delta to Iceberg

```ts
import { syncDeltaToIceberg } from 'xtable-typescript';

const result = await syncDeltaToIceberg('/lake/orders', { formatVersion: 3 });
```

| Option | Meaning |
| --- | --- |
| `target` | A local folder or a [table in a catalog](catalogs-and-storage.md). Defaults to `_iceberg` inside a local Delta table, which VACUUM leaves alone |
| `formatVersion` | `2` or `3`. Defaults to 3 for tables with deletion vectors or variant columns, and to 2 for the others |
| `historyRetentionMs` | How long earlier snapshots stay readable. Defaults to `delta.deletedFileRetentionDuration`, which is one week unless the table sets it |
| `dryRun` | Plans the sync, checks every new file and writes nothing |
| `rebuild` | Makes the Iceberg table again from the current Delta version. The table is back when the sync finishes |
| `concurrency` | Files to read at the same time. Defaults to 16 |
| `signal` | Stops the sync |

The result has the `status` (`created`, `updated` or `up-to-date`), the
`sourceVersion` of the Delta table, the `snapshotId`, the `metadataLocation`,
the numbers of changed files, and `warnings`.

## Row deletes

Format version 3 stores deleted rows as Iceberg deletion vectors and version 2
stores them as position delete files. Choose version 2 for engines that read
Iceberg v2. A later sync with `formatVersion: 3` upgrades the table in place,
and `rebuild` with `formatVersion: 2` goes back.

When a Delta RESTORE brings deleted rows back in version 3, the sync adds the
data file again. It uses two snapshots for this, and the first one has the
summary `xtable.partial`.

## Schema changes

Columns keep their field IDs through every change. Tables with column mapping
use the IDs of Delta. A name mapping in the table properties covers data files
that carry no field IDs.

Tables with column mapping and list or map columns need the IDs of the list and
map entries in their Parquet files. Rewrite such a table with a writer that
stores them, or without column mapping, to sync it.

## Partitions

Partition columns become identity partitions. Partition times such as
`2024-01-02 03:04:05` have no time zone, and the sync reads them as UTC and adds
a warning.

Partition columns of type `date`, `string`, `integer` and `long` read the same in
every engine. For `double` and `float` partition columns the sync adds a warning
that recommends Spark, because PyIceberg 0.12 rounds doubles there and still
shows deleted rows where the value is NaN.

## Keep the tables in step

The Iceberg table is a copy of the Delta table, so write to Delta and sync
afterwards. Compaction of the Iceberg table with Spark or another engine keeps
the rows as they are, and the next sync works with the result.

The Iceberg table has `gc.enabled=false`. This protects the data files that both
tables share, and the sync itself removes old Iceberg metadata after
`historyRetentionMs`. Run VACUUM on the Delta table as usual.

After you move or copy the folder of a table, sync once with `rebuild`, because
Iceberg metadata holds absolute locations.
