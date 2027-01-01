# Command line

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

```text
xtable delta-to-iceberg <delta table> [options]
xtable hudi-to-iceberg <Copy-on-Write table> [options]
xtable iceberg-to-delta <iceberg table> [options]
xtable match <delta table> <iceberg table> [--delta-version <n> | --pin <file>] [--json]
```

| Option | Meaning |
| --- | --- |
| `--target <table>` | Local Iceberg mirrors default to the source's `_iceberg` folder. A local Delta log defaults to the Iceberg table folder |
| `--rest <url>` | Iceberg REST catalog |
| `--warehouse <name>` | Warehouse of the REST catalog |
| `--format-version <2\|3>` | Iceberg format version for `delta-to-iceberg` |
| `--rebuild` | Rebuild the mirror for `delta-to-iceberg` or `iceberg-to-delta` |
| `--dry-run` | Check the planned changes and report the current target in a read-only preview |
| `--json` | Print the result as JSON |
| `--hudi-instant <id>` | Publish the completed Hudi instant selected in a preview |
| `--delta-version <n>` | Read a published Delta version with [match](mirror-pairs.md) |
| `--pin <file>` | Reopen the JSON receipt saved by `match --json` |
| `--version` | Print the installed version |
| `-h`, `--help` | Show usage and available options |

The [Hudi command](hudi-to-iceberg.md) reads local or S3 Copy-on-Write
tables. Use a local directory for a local mirror, or combine `--rest`
and `--target` to publish a named Iceberg table.

The exit code is 0 for a finished sync, 1 for an error and 130 after Ctrl+C.

## REST catalog and S3

```sh
npm install xtable-typescript @aws-sdk/client-s3
export ICEBERG_REST_TOKEN=...
npx xtable delta-to-iceberg s3://lake/sales/orders \
  --rest https://catalog.example.com --target sales.orders
npx xtable iceberg-to-delta sales.events --rest https://catalog.example.com

npm install hudi-typescript
npx xtable hudi-to-iceberg s3://lake/sales/shipments \
  --rest https://catalog.example.com --target sales.shipments
```

| Variable | Meaning |
| --- | --- |
| `ICEBERG_REST_TOKEN` | Bearer token of the REST catalog |
| `AWS_REGION`, `AWS_DEFAULT_REGION` | Region of the bucket |
| `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL` | Endpoint of an S3 compatible server |

S3 credentials come from the usual places of the AWS SDK.

## Scheduled runs

A sync compares both tables and brings over the difference. A run that reports
`up-to-date` can also finish a pending checkpoint or expire old snapshots.
This cron entry syncs every five minutes.

```text
*/5 * * * * cd /srv/lake && npx xtable delta-to-iceberg /lake/orders
```
