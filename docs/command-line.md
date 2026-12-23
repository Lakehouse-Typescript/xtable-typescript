# Command line

```text
xtable delta-to-iceberg <delta table> [options]
xtable iceberg-to-delta <iceberg table> [options]
```

| Option | Meaning |
| --- | --- |
| `--target <table>` | Where the other format goes. Defaults to the same table folder |
| `--rest <url>` | Iceberg REST catalog |
| `--warehouse <name>` | Warehouse of the REST catalog |
| `--format-version <2\|3>` | Iceberg format version for `delta-to-iceberg` |
| `--rebuild` | Make the metadata of the target again from the current source |
| `--dry-run` | Check every file and report the changes without writing |
| `--json` | Print the result as JSON |

The exit code is 0 for a finished sync, 1 for an error and 130 after Ctrl+C.

## REST catalog and S3

```sh
npm install xtable-typescript @aws-sdk/client-s3
export ICEBERG_REST_TOKEN=...
npx xtable delta-to-iceberg s3://lake/sales/orders \
  --rest https://catalog.example.com --target sales.orders
npx xtable iceberg-to-delta sales.events --rest https://catalog.example.com
```

| Variable | Meaning |
| --- | --- |
| `ICEBERG_REST_TOKEN` | Bearer token of the REST catalog |
| `AWS_REGION`, `AWS_DEFAULT_REGION` | Region of the bucket |
| `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL` | Endpoint of an S3 compatible server |

S3 credentials come from the usual places of the AWS SDK.

## Scheduled runs

A sync compares both tables and brings over the difference, so any schedule
works. A run without changes reads the two metadata files and ends. This cron
line syncs every five minutes:

```text
*/5 * * * * cd /srv/lake && npx xtable delta-to-iceberg /lake/orders
```
