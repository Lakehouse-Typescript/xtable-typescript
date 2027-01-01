import { S3Storage } from 'delta-typescript/s3';
import { S3Storage as HudiS3Storage } from 'hudi-typescript/s3';
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import type { PostgreSQLCatalog } from 'iceberg-typescript/catalog-sql';
import { RestCatalog } from 'iceberg-typescript/rest';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  getXTableErrorCode,
  openMirrorPair,
  scanMirrorPair,
  syncHudiToIceberg,
  syncDeltaToIceberg,
  syncIcebergToDelta,
} from '../../src/index.js';
import type {
  HudiToIcebergPreview,
  HudiToIcebergResult,
  DeltaToIcebergResult,
  IcebergToDeltaResult,
  RestStoreCatalog,
  SqlStoreCatalog,
  XTableErrorCode,
} from '../../src/index.js';

const rest = await RestCatalog.connect('http://localhost:8181', { fileIO: () => localFileIO });
const sql = await SQLiteCatalog.open('catalog.db', { name: 'lake', warehouse: '/lake' });
const table = { namespace: ['sales'], name: 'orders' };
declare const postgres: PostgreSQLCatalog;
export const sqlAdapters: SqlStoreCatalog[] = [sql, postgres];
export const restAdapter: RestStoreCatalog = rest;
await syncDeltaToIceberg('/lake/orders', { target: { catalog: postgres, table }, rebuild: true });
const storage = new S3Storage({ bucket: 'lake', prefix: 'orders' });
const signal = AbortSignal.timeout(60_000);

const first: DeltaToIcebergResult = await syncDeltaToIceberg('/lake/orders');
await syncDeltaToIceberg(new URL('file:///lake/orders'), {
  target: '/lake/orders-iceberg',
  formatVersion: 2,
});
await syncDeltaToIceberg(
  { storage, location: 's3://lake/orders' },
  { target: { catalog: rest, table, io: localFileIO }, dryRun: true, historyRetentionMs: 0, signal },
);
const second: IcebergToDeltaResult = await syncIcebergToDelta({ catalog: sql, table }, { rebuild: true });
export const versions: [bigint, bigint | undefined] = [first.sourceVersion, second.version];

// @ts-expect-error Only versions 2 and 3 exist.
await syncDeltaToIceberg('/lake/orders', { formatVersion: 1 });
// @ts-expect-error The Delta log has no format version.
await syncIcebergToDelta('/lake/orders', { formatVersion: 2 });

export const code: XTableErrorCode | undefined = getXTableErrorCode(new Error('other'));

const preview = await syncDeltaToIceberg('/lake/orders', { dryRun: true });
const reverse = await syncIcebergToDelta('/lake/orders', { dryRun: true });
export const modes: [true, true, false, false] = [
  preview.dryRun,
  reverse.dryRun,
  first.dryRun,
  second.dryRun,
];
// @ts-expect-error A preview carries the previous target state.
export const applied: DeltaToIcebergResult = preview;

if (preview.targetState === 'existing') {
  preview.metadataLocation.toUpperCase();
} else {
  const missing: undefined = preview.snapshotId;
  void missing;
}
if (reverse.targetState === 'existing') {
  reverse.version.toString();
} else {
  const missing: undefined = reverse.version;
  void missing;
}

await syncHudiToIceberg('/lake/sales/orders', { target: { catalog: sql, table } });
await syncHudiToIceberg(new HudiS3Storage('s3://lake/sales/orders'), {
  target: { catalog: rest, table, io: localFileIO },
  dryRun: true,
  signal,
});
const hudiPlan: HudiToIcebergPreview = await syncHudiToIceberg('/lake/hudi', { dryRun: true });
if (hudiPlan.sourceInstant !== undefined) {
  await syncHudiToIceberg('/lake/hudi', { sourceInstant: hudiPlan.sourceInstant });
}
// @ts-expect-error A Hudi instant is an exact string of digits.
await syncHudiToIceberg('/lake/hudi', { sourceInstant: 123 });
if (hudiPlan.targetState === 'existing') {
  hudiPlan.metadataLocation.toUpperCase();
} else {
  const missing: undefined = hudiPlan.snapshotId;
  void missing;
}
export const hudiSync: HudiToIcebergResult = await syncHudiToIceberg('/lake/hudi', { signal });
// @ts-expect-error A read-only plan is distinct from a completed sync.
export const hudiApplied: HudiToIcebergResult = hudiPlan;

const readers = {
  delta: { storage, location: 's3://lake/orders' },
  iceberg: { catalog: rest, table, io: localFileIO },
};
const pair = await openMirrorPair({ ...readers, deltaVersion: 0n, signal });
const rows = scanMirrorPair(pair, { columns: ['id', 'amount'] });
for await (const row of rows.delta) {
  void row.amount;
  // @ts-expect-error The scan projects only id and amount.
  void row.description;
}
for await (const row of rows.iceberg) {
  void row.id;
  // @ts-expect-error Both readers share the projection.
  void row.description;
}
declare const field: 'day' | 'amount';
const mixed = scanMirrorPair(pair, { columns: ['id', field] });
for await (const row of mixed.delta) {
  const key: { id: unknown } = row;
  // @ts-expect-error The selected field may be day.
  const price: { amount: unknown } = row;
  void [key, price];
}
declare const selection: readonly ['day'] | readonly ['amount'];
for await (const row of scanMirrorPair(pair, { columns: selection }).iceberg) {
  // @ts-expect-error The selected tuple contains one field.
  const both: { day: unknown; amount: unknown } = row;
  void both;
}
const replay = await openMirrorPair({ ...readers, pin: pair.pin });
export const ids: [string, string | null, number] = [
  replay.pin.deltaVersion,
  replay.pin.icebergSnapshotId,
  replay.pin.icebergSchemaId,
];
// @ts-expect-error Decimal strings belong to the serialized receipt.
await openMirrorPair({ ...readers, deltaVersion: '1' });
// @ts-expect-error A receipt already selects the version.
await openMirrorPair({ ...readers, deltaVersion: 1n, pin: pair.pin });
