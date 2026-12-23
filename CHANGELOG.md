# Changelog

## 0.1.0

- Read a Delta table as Iceberg with `syncDeltaToIceberg`, and an Iceberg table as Delta with `syncIcebergToDelta`. Both write metadata only.
- Carry row deletes in both directions: Delta deletion vectors, Iceberg deletion vectors, position deletes and equality deletes.
- Bring over the changes since the last sync, including schema changes, new partitioning, compaction and RESTORE.
- Keep Iceberg tables in local folders and in the REST and SQL catalogs of `iceberg-typescript`, with data on local disks or object storage.
- Check every data file before publishing, and name the file and column that the two formats would read differently.
- Run a sync from the command line with `xtable`.
