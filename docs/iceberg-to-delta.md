# Iceberg to Delta

```ts
import { syncIcebergToDelta } from 'xtable-typescript';

const result = await syncIcebergToDelta('/lake/events');
```

| Option | Meaning |
| --- | --- |
| `target` | A local folder or a [storage adapter](catalogs-and-storage.md). Defaults to the folder of a local Iceberg table |
| `dryRun` | Checks new files and changed deletes in a read-only preview |
| `rebuild` | Publishes a new Delta version containing the current Iceberg snapshot |
| `concurrency` | Files to read at the same time. Defaults to 16 |
| `signal` | Stops the sync |

The result has the `status` (`created`, `updated` or `up-to-date`), the
`sourceSnapshotId`, the Delta `version`, the numbers of changed files, and
`warnings`.

Tables of Iceberg format versions 1, 2 and 3 with Parquet data files are
supported.

## Row deletes

Deletion vectors, position deletes and equality deletes all become Delta
deletion vectors in the `_xtable` folder. A sync reads the deletes of the files
that changed.

## Columns

The Delta table starts with the simplest layout and uses column mapping when
renamed or re-added columns need it. Delta readers then need reader version 2,
or 3 for tables with deletion vectors.

Delta has no `time`, `timestamp_ns`, `geometry` or `geography` type, and its
column names ignore case. Use other types and names for tables that you sync.
After adding a column with an initial default to an Iceberg table, compact the
older files once, so that they hold the default value.

## Partitions

Identity partition columns become Delta partition columns when every live file
has a value or null for them. Tables with other transforms, such as `day` or
`bucket`, become tables without partition columns, and file statistics take
over the pruning.

## Table maintenance

Write to Iceberg and sync afterwards. Sync again after compaction or snapshot
expiry, so that the Delta table points to the new files.

Keep the cleanup of data files in Iceberg. The Delta table is set up so that
VACUUM keeps every file that Iceberg may still use. The sync writes a
checkpoint every ten versions and cleans up the Delta log by itself.
If a checkpoint is interrupted, a repeat sync at that version completes it
and keeps the same Delta version. A dry run leaves maintenance for the next
regular sync.

Cleanup uses `delta.logRetentionDuration`, which defaults to 30 days. XTable
checks each retained version before removing old deletion vectors, including
vectors used only by an intermediate version. If the interval needs correction,
the checkpoint stays available and a warning explains why cleanup was deferred.

Spark's `remove_orphan_files` skips the `_delta_log` and `_xtable` folders. With
`iceberg-typescript`, pass the data folder:

```ts
import { removeOrphanFiles } from 'iceberg-typescript/maintenance';

await removeOrphanFiles(table, { location: '/lake/events/data' });
```

## Another folder for the Delta log

With a `target` elsewhere, the log refers to the data files by absolute path.
Spark and delta-rs read such tables directly. In `delta-typescript`, allow it
with `new FileStorage(folder, { allowExternalFiles: true })`.
