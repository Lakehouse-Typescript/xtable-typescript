# Catalogs and object storage

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

Pass a table of a catalog wherever a sync takes an Iceberg table. The REST, SQL
and other catalogs of
[iceberg-typescript](https://www.npmjs.com/package/iceberg-typescript) work.

Each sync captures the table name, namespace and explicit locations when it
starts. On a commit conflict, XTable reloads the latest metadata for the same
tables. Keep the catalog and storage clients open until the sync completes.

## Delta on S3 to an Iceberg REST catalog

```sh
npm install xtable-typescript @aws-sdk/client-s3
```

```ts
import { S3Storage } from 'delta-typescript/s3';
import { RestCatalog } from 'iceberg-typescript/rest';
import { createS3FileIO } from 'iceberg-typescript/s3';
import { syncDeltaToIceberg } from 'xtable-typescript';

const io = createS3FileIO({ region: 'us-east-1' });
const catalog = await RestCatalog.connect('https://catalog.example.com', {
  token: process.env.ICEBERG_REST_TOKEN,
  fileIO: () => io,
});

await syncDeltaToIceberg(
  {
    storage: new S3Storage({ bucket: 'lake', prefix: 'sales/orders', region: 'us-east-1' }),
    location: 's3://lake/sales/orders',
  },
  { target: { catalog, table: { namespace: ['sales'], name: 'orders' }, io } },
);
```

The first sync publishes the complete mirror through a catalog transaction
or registers the finished metadata file. Later syncs commit to that table.
The namespace has to exist. The Iceberg table gets the location of the Delta
table and keeps its metadata in the `_iceberg` folder there, so give the
namespace a location that contains the Delta table, such as `s3://lake/sales`.
Set `location` next to `table` to place a new table somewhere else.
Choose a location whose catalog permissions cover the shared Parquet files.

## Rebuild a catalog mirror

A rebuild uses the catalog's `replaceTransaction` method. The previous table
remains available until the catalog accepts the new metadata. A preview checks
that the adapter supports replacement. When the source table is the same,
XTable starts with the existing field IDs and applies column renames inside
the transaction. It checks the resulting schema before writing the files.

Choose a fresh table name for a lower format version, a catalog that assigns
different field IDs, or an adapter that supports creation only. Verify the
new table before directing readers to it.

## Iceberg in a catalog to Delta

```ts
await syncIcebergToDelta(
  { catalog, table: { namespace: ['sales'], name: 'events' }, io },
  {
    target: {
      storage: new S3Storage({ bucket: 'lake', prefix: 'sales/events', region: 'us-east-1' }),
      location: 's3://lake/sales/events',
    },
  },
);
```

Use the location of the Iceberg table as the target, so that both tables share
one folder.

## SQL catalogs

```ts
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';

const catalog = await SQLiteCatalog.open('/lake/catalog.db', { name: 'lake', warehouse: '/lake' });
await catalog.createNamespace(['sales']);
await syncDeltaToIceberg('/lake/sales/orders', {
  target: { catalog, table: { namespace: ['sales'], name: 'orders' } },
});
```

## Other stores

`delta-typescript` has adapters for Azure, Google Cloud Storage and R2, and
`iceberg-typescript` has the matching file access. Pass them as `storage` and
`io` in the same way, with the URI of the table root as `location`.
