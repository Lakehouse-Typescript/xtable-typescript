# Delta to Iceberg

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

[Row deletes](#row-deletes) · [Schema changes](#schema-changes) · [Partitions](#partitions) · [Keep the tables in step](#keep-the-tables-in-step) · [Verify the mirror layout](#verify-the-mirror-layout) · [Verify a restored Delta table](#verify-a-restored-delta-table) · [Rebuild a local mirror](#rebuild-a-local-mirror)

```ts
import { syncDeltaToIceberg } from 'xtable-typescript';

const result = await syncDeltaToIceberg('/lake/orders', { formatVersion: 3 });
```

| Option | Meaning |
| --- | --- |
| `target` | A local folder or a [table in a catalog](catalogs-and-storage.md). Defaults to `_iceberg` inside a local Delta table, which VACUUM leaves alone |
| `formatVersion` | `2` or `3`. Defaults to 3 for tables with deletion vectors or variant columns, and to 2 for the others |
| `historyRetentionMs` | How long earlier snapshots stay readable. Defaults to `delta.deletedFileRetentionDuration`, which is one week unless the table sets it |
| `dryRun` | Checks the planned changes and reports the current target in a read-only preview |
| `rebuild` | Prepares a complete mirror of the current Delta version, then publishes it in one commit |
| `concurrency` | Files to read at the same time. Defaults to 16 |
| `signal` | Stops the sync |

The result has the `status` (`created`, `updated` or `up-to-date`), the
`sourceVersion` of the Delta table, the `snapshotId`, the `metadataLocation`,
the numbers of changed files, and `warnings`.

## Row deletes

Format version 3 stores deleted rows as Iceberg deletion vectors and version 2
stores them as position delete files. Choose version 2 for engines that read
Iceberg v2. A later sync with `formatVersion: 3` upgrades the table in place,
and a local rebuild with `formatVersion: 2` creates a v2 mirror.
For a catalog table, choose a fresh target to move from v3 to v2.

For version 2, XTable writes one Parquet delete file per affected data file.
It encodes up to 65,536 positions at a time in each concurrent write. Local
storage and adapters with staged writes receive the encoded groups as they
are ready. Whole-file adapters buffer the encoded file until the final write.
Lower `concurrency` to reduce the number of files being encoded at once.

When a Delta RESTORE brings deleted rows back in version 3, the sync adds the
data file again. It uses two snapshots for this, and the first one has the
summary `xtable.partial`.

## Schema changes

Columns keep their field IDs through every change. Tables with column mapping
use the IDs of Delta. A name mapping in the table properties covers data files
that identify fields by name.

Tables with column mapping and list or map columns need the IDs of the list and
map entries in their Parquet files. Rewrite such a table with a writer that
stores them, or switch to a layout with column mapping turned off before syncing.

Delta files can carry extra physical columns. For name-based tables the
mirror reserves their field IDs, so a new column starts with nulls in
earlier files. ID-mapped tables follow the IDs in the Delta schema.
The first sync of an earlier mirror checks the files once. Use
`dryRun: true` to preview the check. If the preview reports a conflict
with a published ID, preview a rebuild with `rebuild: true` as well.
A compatible layout keeps the original Parquet data in place.

## Partitions

Partition columns become identity partitions. For partition times with an implicit
time zone, such as `2024-01-02 03:04:05`, the sync uses UTC and includes
a warning about that choice.

XTable preserves the full range of signed day counts and microsecond timestamps
in identity partitions, including expanded years.

Partition columns of type `string`, `integer` and `long` read the same in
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

By default, XTable uses the full `delta.deletedFileRetentionDuration` interval,
including microseconds, and rounds the total up to a whole millisecond.
If the setting needs correction, XTable keeps the snapshots and returns a
warning. Set `historyRetentionMs` to choose an explicit retention period.

After you move or copy the folder of a table, sync once with `rebuild`, because
Iceberg metadata holds absolute locations.

## Verify the mirror layout

XTable records the Iceberg schema ID, partition spec ID and name mapping
in `xtable.target.layout`. A change to any of these can affect the rows a
reader sees at the same snapshot. If a sync returns `TARGET_CHANGED`,
preserve the target edits and preview a rebuild with
`{ rebuild: true, dryRun: true }`.

## Verify a restored Delta table

Each sync records a fingerprint of the Delta source location, schema, reader
settings, partitions, active files, column statistics and deletion vectors in the Iceberg
property `xtable.source.fingerprint`. A preview and a regular sync both check
the last mirrored version. A Delta `RESTORE` commit advances the log normally.
If Delta log retention has expired that version, XTable compares the live
files, refreshes changed or unverified file metrics and reads the current
deletion vectors again. Equivalent JSON and structured checkpoint statistics
share the same fingerprint.

A typed checkpoint can store a millisecond maximum for microsecond data.
XTable includes the whole millisecond in the Iceberg upper bound, so filters
still find rows near its end. Explicit microsecond statistics in the Delta
log retain their precision.

XTable checks the statistics of a retained Parquet file when a later Delta
commit changes its add action. If bounds contradict each other or the null
count, Iceberg can still scan the file and use the other columns for pruning.
The first sync of an older mirror checks its stored file metrics once. Preview
the refresh with `{ dryRun: true }`. Matching files keep their existing
deletion vectors, and the next sync can return `up-to-date`.

A backup can reuse the same table ID and version for different rows. When
the saved version differs, XTable reports `TARGET_MISMATCH` and keeps the
published mirror intact. Confirm the source location, then preview the
replacement with `{ rebuild: true, dryRun: true }`. Use `{ rebuild: true }`
to publish it, or choose a fresh target. Use the same one-time rebuild to
upgrade a mirror created before XTable recorded fingerprints. An older
mirror that combined millisecond and microsecond writers can also need
this step after a checkpoint stores just the typed statistics.

## Rebuild a local mirror

A rebuild writes the next numbered metadata file in the same directory.
Readers can keep using the previous metadata while the replacement is prepared.
The replacement starts a fresh snapshot history. The old metadata files stay
in place, and the source still controls how long the Parquet files remain
available.

Use `{ rebuild: true, dryRun: true }` to inspect the proposed file counts.
The preview includes the current mirror's metadata location and snapshot ID.
