# XTable TypeScript - Sync table metadata across Iceberg, Delta Lake and Hudi

Let two table formats share the same Parquet files. XTable writes the metadata for an Iceberg mirror of a Delta Lake or Apache Hudi Copy-on-Write table. It can also create a Delta Lake mirror of an Iceberg table.

Node.js 22.15+ · [`xtable-typescript` on npm](https://www.npmjs.com/package/xtable-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/xtable-typescript/blob/main/FEATURES.md) · [Sync and metadata guide](docs/usage.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

[![CI](https://github.com/Lakehouse-Typescript/xtable-typescript/actions/workflows/ci.yml/badge.svg)](https://github.com/Lakehouse-Typescript/xtable-typescript/actions/workflows/ci.yml)

<a id="install-and-start"></a>

## Quick start

Write an order with Delta Lake, then read it through Apache Iceberg. Install XTable and both table libraries.

```sh
npm install xtable-typescript delta-typescript iceberg-typescript
```

Save this as `mirror.mjs` and run `node mirror.mjs`. It syncs the table twice and removes its temporary directory when it finishes.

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

| Output | What happened |
| --- | --- |
| `created` | The first sync wrote Iceberg metadata to `_iceberg`. |
| `42n` | The Iceberg reader found the order written through Delta. |
| `up-to-date` | The second sync verified the same Delta snapshot and reused the mirror. |

## Reopen a report

To reproduce a report, [save the publication shared by both formats](docs/mirror-pairs.md). Replace the paths with an existing Delta table and its Iceberg mirror. The first command records the pair in `close.json`. The second reopens that exact pair, even after another sync.

```sh
npx xtable match /lake/orders /lake/orders/_iceberg --json > close.json
npx xtable match /lake/orders /lake/orders/_iceberg --pin close.json
```

Keep the table history, metadata and shared files for as long as you need to reproduce the report.

## Sync an existing table

Choose a direction and run the [CLI](docs/command-line.md) after each source commit. Use `--dry-run` to preview a sync.

Hudi mirrors [preserve compatible identity partitions](docs/hudi-to-iceberg.md#preserve-identity-partitions) and follow upserts, deletes and nullable column additions. Use the [TypeScript API](docs/hudi-to-iceberg.md#publish-to-an-iceberg-catalog) to publish Hudi tables from a local directory or object storage to an Iceberg catalog.

[Delta to Iceberg](docs/delta-to-iceberg.md) · [Hudi to Iceberg](docs/hudi-to-iceberg.md) · [Iceberg to Delta](docs/iceberg-to-delta.md) · [Catalogs and storage](docs/catalogs-and-storage.md) · [Resume a sync](docs/usage.md#resume-an-interrupted-sync)

## Command line

Run `npx xtable --help` to see available options. Run `npx xtable --version` to check the installed version.

For a Delta directory you keep on disk, run `npx xtable delta-to-iceberg ./orders --dry-run --json` to preview the sync. The [publication example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/publication-replay.md) reopens matching versions after a column rename.

[Add Spark to the example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/delta-spark-iceberg.md) to filter the Delta rows before the sync.

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/quickstart.mjs). The first sync creates the mirror. The second reports `up-to-date`.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `xtable`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `xtable` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/xtable" --version
```
