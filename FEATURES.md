# XTable TypeScript features

[Quick start](README.md#install-and-start) · [xtable-typescript](README.md)

## Share Parquet data

- [Expose a Hudi Copy-on-Write snapshot as Iceberg](docs/hudi-to-iceberg.md), including upserts and deletes, using the original Parquet files.
- Read a Delta table through Iceberg or an Iceberg table through Delta by writing companion metadata.
- Keep the Parquet files in place and carry over column changes, partition information and file statistics.

## Preserve row deletes

- Translate Delta deletion vectors into Iceberg position deletes or deletion vectors.
- Convert Iceberg equality deletes, position deletes and deletion vectors into Delta deletion vectors.

## Preview a sync

- Use `dryRun: true` to inspect proposed actions and counts before writing metadata.
- Read `targetState` to distinguish a new target from an existing Iceberg metadata location or Delta version.

[Use the TypeScript API](README.md#use-the-typescript-api) · [What a sync carries over](README.md#what-a-sync-carries-over) · [Distinguish a preview from a completed sync](README.md#distinguish-a-preview-from-a-completed-sync) · [Inspect the target before applying a preview](README.md#inspect-the-target-before-applying-a-preview) · [Catalogs and storage](docs/catalogs-and-storage.md)
