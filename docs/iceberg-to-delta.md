# Iceberg to Delta

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

[Row deletes](#row-deletes) · [Columns](#columns) · [Partitions](#partitions) · [Table maintenance](#table-maintenance) · [Another folder for the Delta log](#another-folder-for-the-delta-log)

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

XTable checks deletion vector positions against the data file row count. It
reads adjacent blobs in the same Puffin file together in ranges of up to 8 MiB,
with a dedicated read for each larger blob. Storage adapters with whole-file
reads fetch each shared Puffin file once per plan.

When a data file has only position deletes, XTable reads `file_path` and
`pos` directly from Parquet, Avro or ORC delete files. It reads each shared
delete file once for these tasks, even with `concurrency: 1`. Each position
counts once, including when several files delete the same row. Preview and
sync both reject positions outside the data file and mismatched delete counts
with `CORRUPT_DATA` before publishing a Delta version.

For equality deletes, mixed deletes and files that need Iceberg's path
resolution or decryption, XTable scans up to `concurrency` data files per
batch. It tracks surviving rows with one bit per row. Set `concurrency: 1`
to keep this bitmap to one file at a time. A file with one million rows needs
125,000 bytes for the bitmap. Scan buffers and the encoded Delta vectors use
additional memory.

## Columns

The Delta table starts with the simplest layout and uses column mapping when
renamed or re-added columns need it. Delta readers then need reader version 2,
or 3 for tables with deletion vectors.

Before syncing, convert `time`, `timestamp_ns`, `geometry` and `geography`
columns to types that Delta can represent. Choose column names that remain
distinct when compared case-insensitively.
After adding a column with an initial default to an Iceberg table, compact the
older files once, so that they hold the default value.

## Partitions

Identity partition columns become Delta partition columns when every live file
has a value or null for them. For other transforms, such as `day` or
`bucket`, XTable creates an unpartitioned Delta table and uses file
statistics for pruning.

For dates in years 0001 through 9999, Delta can read the identity partition
directly. If any file uses a date outside this range, XTable keeps that column
in Parquet and preserves the other compatible partition columns. Include the
date column in each Parquet file when writing expanded years.

## Table maintenance

Write to Iceberg and sync afterwards. Sync again after compaction or snapshot
expiry, so that the Delta table points to the new files.

The first sync after upgrading checks earlier file statistics and physical
column names. Preview this check with `dryRun: true`. A field added under a
previously used name reads as null in files written before its field ID existed.
The sync chooses a physical name distinct from both live and dropped columns.

When a file returns between syncs, the sync checks its manifest row count
against the Parquet footer. Corrected metrics refresh the Delta log while
retaining the Parquet data and applicable deletes.
Conflicting counts or bounds turn off pruning for that column only.

A sync checks the schema, partition definitions and column mapping as well
as their IDs. After a restore, a new rename can reuse the same schema ID at
the same snapshot. Preview reports the change in `schemaChanged`, and the next sync refreshes the Delta schema.

The Delta transaction log records the source snapshot, target version and
a check value that ties them to the mirror schema and table identity.
Checkpoints preserve these markers. For mirrors created by older releases,
keep the last sync commit JSON through the next update. If the markers
disagree, review any edits on the Delta side and preview a rebuild with
`{ rebuild: true, dryRun: true }`. An approved rebuild marks removed rows
as data changes for streaming readers.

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
