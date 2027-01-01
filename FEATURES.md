# XTable TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](docs/usage.md)

## Share Parquet data

- [Expose a Hudi Copy-on-Write snapshot as Iceberg](docs/hudi-to-iceberg.md), including nested structs, arrays, maps, identity partitions, upserts, deletes and nullable column additions, using the original Parquet files. Publish local and object storage snapshots to a [SQL or REST catalog](docs/hudi-to-iceberg.md#publish-to-an-iceberg-catalog).
- Read a Delta table through Iceberg or an Iceberg table through Delta by writing companion metadata.
- Keep the Parquet files in place and carry over column changes, partition information and file statistics.
- [Reopen a published Delta and Iceberg pair](docs/mirror-pairs.md) by Delta version or saved JSON receipt.
- [Compare the published rows](docs/mirror-pairs.md#compare-the-published-rows) with projected, date-aware scans and duplicate counts.

## Preserve row deletes

- Translate Delta deletion vectors into Iceberg position deletes or deletion vectors.
- Convert Iceberg equality deletes, position deletes and deletion vectors into Delta deletion vectors.

## Preview a sync

- Use `dryRun: true` to inspect proposed actions and counts before writing metadata.
- Read `targetState` to distinguish a new target from an existing Iceberg metadata location or Delta version.

[Use the TypeScript API](docs/usage.md#use-the-typescript-api) · [What a sync carries over](docs/usage.md#what-a-sync-carries-over) · [Distinguish a preview from a completed sync](docs/usage.md#distinguish-a-preview-from-a-completed-sync) · [Inspect the target before applying a preview](docs/usage.md#inspect-the-target-before-applying-a-preview) · [Catalogs and storage](docs/catalogs-and-storage.md)
