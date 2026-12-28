# XTable TypeScript — Sync Iceberg, Delta Lake and Hudi tables

Share Parquet files across table formats by writing a second set of metadata. Sync Delta Lake or Apache Hudi Copy-on-Write tables to Apache Iceberg, or create a Delta Lake mirror of an Iceberg table.

Node.js 22.15+ · [`xtable-typescript` on npm](https://www.npmjs.com/package/xtable-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/xtable-typescript/blob/main/FEATURES.md) · [Sync and metadata guide](docs/usage.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

[![CI](https://github.com/Lakehouse-Typescript/xtable-typescript/actions/workflows/ci.yml/badge.svg)](https://github.com/Lakehouse-Typescript/xtable-typescript/actions/workflows/ci.yml)

<a id="install-and-start"></a>

## Quick start

Install XTable with the Delta writer and Iceberg reader for this local example.

```sh
npm install xtable-typescript delta-typescript iceberg-typescript
```

Save this as `mirror.mjs` and run `node mirror.mjs`. It writes a Delta order, creates an Iceberg mirror and reads the ID through Iceberg.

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

Expect `created`, `42n` and `up-to-date`. The first sync writes Iceberg metadata to `_iceberg`. The second reuses the mirror because the Delta version is unchanged. The script removes its temporary directory on exit.

## Sync an existing table

Choose a direction and run the [CLI](docs/command-line.md) after each source commit. Use `--dry-run` to preview a sync. Hudi mirrors [preserve compatible identity partitions](docs/hudi-to-iceberg.md#preserve-identity-partitions) and follow upserts, deletes and nullable column additions. Use the [TypeScript API](docs/hudi-to-iceberg.md#publish-to-an-iceberg-catalog) to publish Hudi tables from a local directory or object storage to an Iceberg catalog.

[Delta to Iceberg](docs/delta-to-iceberg.md) · [Hudi to Iceberg](docs/hudi-to-iceberg.md) · [Iceberg to Delta](docs/iceberg-to-delta.md) · [Catalogs and storage](docs/catalogs-and-storage.md) · [Resume a sync](docs/usage.md#resume-an-interrupted-sync)

[Add Spark to the example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/delta-spark-iceberg.md) to filter the Delta rows before the sync.
