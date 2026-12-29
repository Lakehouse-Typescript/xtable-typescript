import { createHash } from 'node:crypto';
import { getDeltaErrorCode } from 'delta-typescript';
import type { DeltaTable } from 'delta-typescript';
import type { IcebergTable } from 'iceberg-typescript/table';
import { XTableError } from '../errors.js';
import type { IcebergStore } from '../iceberg-store.js';
import { storageKey } from '../locations.js';
import { sourceFormatProperty } from '../origin.js';
import { nameMappingProperty } from '../name-mapping.js';
import { sourceMetricsKey, type FingerprintMode } from './metrics.js';
import { planSchema } from './schema.js';
import { vectorKey } from './vectors.js';

const properties = {
  sourceFormat: sourceFormatProperty,
  sourceId: 'xtable.source.id',
  sourceVersion: 'xtable.source.version',
  fingerprint: 'xtable.source.fingerprint',
  snapshotId: 'xtable.target.snapshot-id',
  layout: 'xtable.target.layout',
  metricsVersion: 'xtable.target.metrics-version',
  reservedIds: 'xtable.target.reserved-field-ids',
} as const;

// Version 2 includes conservative timestamp maxima from typed checkpoints.
const metricsVersion = '2';

/** What the last sync recorded in the Iceberg table. */
export interface TargetState {
  readonly sourceId: string;
  /** Undefined when the table was created but never filled. */
  readonly sourceVersion: bigint | undefined;
  readonly fingerprint: string | undefined;
  /** Maintenance rewrote files after the last sync without changing rows. */
  readonly rewritten: boolean;
  /** Whether file metrics follow the current pruning rules. */
  readonly metricsVerified: boolean;
  /** Extra physical IDs in files checked at the mirrored source version. */
  readonly reservedIds: ReadonlySet<number> | undefined;
}

export function creationProperties(delta: DeltaTable): Record<string, string> {
  return {
    [properties.sourceFormat]: 'DELTA',
    [properties.sourceId]: delta.metadata.id,
    // Delta owns the data files, so Iceberg maintenance must never delete them.
    'gc.enabled': 'false',
    'write.metadata.delete-after-commit.enabled': 'true',
  };
}

// Schema, partition and name-mapping changes can leave the snapshot untouched.
function targetLayout(table: IcebergTable<string | undefined>): string {
  const mapping = table.properties()[nameMappingProperty] ?? '';
  return JSON.stringify([
    table.metadata['current-schema-id'],
    table.spec()['spec-id'],
    createHash('sha256').update(mapping).digest('base64url'),
  ]);
}

export function syncProperties(
  delta: DeltaTable,
  table: IcebergTable<string | undefined>,
  sourceLocation: string,
  reservedIds: ReadonlySet<number>,
): Record<string, string> {
  const snapshot = table.currentSnapshot();
  const fingerprint = snapshotFingerprint(delta, sourceLocation);
  const ids = [...reservedIds].filter((id) => id > table.metadata['last-column-id']).sort((a, b) => a - b);
  return {
    [properties.sourceId]: delta.metadata.id,
    [properties.sourceVersion]: String(delta.version),
    [properties.fingerprint]: fingerprint,
    [properties.snapshotId]: snapshot ? String(snapshot['snapshot-id']) : '',
    [properties.layout]: targetLayout(table),
    [properties.metricsVersion]: metricsVersion,
    [properties.reservedIds]: JSON.stringify([reservationTag(fingerprint, ids), ...ids]),
  };
}

function sortedEntries(values: Readonly<Record<string, string | null>>) {
  return Object.keys(values)
    .sort()
    .map((key) => [key, values[key]]);
}

/** Identify the logical snapshot independently of checkpoint row order and integer decoding. */
function snapshotFingerprint(
  delta: DeltaTable,
  location: string,
  mode: FingerprintMode = 'fingerprint',
): string {
  const { metadata, protocol } = delta;
  const hash = createHash('sha256').update(
    JSON.stringify([
      storageKey(location),
      metadata.id,
      String(delta.version),
      metadata.schemaString,
      metadata.partitionColumns,
      sortedEntries(metadata.configuration),
      metadata.format.provider,
      sortedEntries(metadata.format.options),
      protocol.minReaderVersion,
      protocol.readerFeatures?.toSorted() ?? [],
    ]),
  );
  const statistics = createHash('sha256');
  const metricKey = sourceMetricsKey(planSchema(delta, undefined, 3), mode);
  const files = delta.files().toSorted((a, b) => {
    if (a.path === b.path) {
      return 0;
    }
    return a.path < b.path ? -1 : 1;
  });
  for (const file of files) {
    hash.update(
      JSON.stringify([
        file.path,
        String(file.size),
        String(file.modificationTime),
        sortedEntries(file.partitionValues),
        vectorKey(file.deletionVector),
      ]),
    );
    statistics.update(metricKey(file));
  }
  return 'v1:' + hash.digest('hex') + ':' + statistics.digest('hex');
}

export function snapshotSummary(delta: DeltaTable): Record<string, string> {
  return {
    [properties.sourceFormat]: 'DELTA',
    [properties.sourceId]: delta.metadata.id,
    [properties.sourceVersion]: String(delta.version),
  };
}

// Earlier writers can advance a mirror while preserving unrelated properties.
// Only the matching version certifies that all live files were checked.
function reservationTag(fingerprint: string, ids: readonly number[]) {
  return createHash('sha256').update(fingerprint).update(JSON.stringify(ids)).digest('base64url');
}

function readReservedIds(
  text: string | undefined,
  fingerprint: string | undefined,
): ReadonlySet<number> | undefined {
  if (!text || !fingerprint) {
    return;
  }
  let items: unknown;
  try {
    items = JSON.parse(text);
  } catch {
    return;
  }
  if (!Array.isArray(items)) {
    return;
  }
  const ids = items.slice(1);
  if (
    ids.every((id) => Number.isSafeInteger(id) && id > 0) &&
    items[0] === reservationTag(fingerprint, ids)
  ) {
    return new Set(ids);
  }
}

/** Checks that the table is a mirror that nobody else wrote to, and reads its state. */
export function readTargetState(table: IcebergTable, store: IcebergStore): TargetState {
  const values = table.properties();
  const sourceId = values[properties.sourceId];
  if (values[properties.sourceFormat] !== 'DELTA' || !sourceId) {
    throw new XTableError(
      'TARGET_MISMATCH',
      `${store.name} is an Iceberg table of its own, not a copy of a Delta table`,
    );
  }
  const version = values[properties.sourceVersion];
  if (version !== undefined && !/^(?:0|[1-9]\d*)$/.test(version)) {
    throw new XTableError(
      'CORRUPT_DATA',
      `Invalid Delta version in ${store.name}. Restore the mirror metadata or choose a new --target.`,
    );
  }
  return {
    sourceId,
    sourceVersion: version === undefined ? undefined : BigInt(version),
    fingerprint: values[properties.fingerprint],
    reservedIds: readReservedIds(values[properties.reservedIds], values[properties.fingerprint]),
    metricsVerified: values[properties.metricsVersion] === metricsVersion,
    rewritten:
      values[properties.layout] === undefined || (values[properties.snapshotId] ?? '') !== currentId(table),
  };
}

/** Refuses a table with rows that another writer added or removed. */
export function assertOnlyRewritten(table: IcebergTable, store: IcebergStore): void {
  if (table.properties()['gc.enabled'] !== 'false') {
    throw new XTableError(
      'TARGET_CHANGED',
      `Restore gc.enabled=false on ${store.name} to protect the shared data files`,
    );
  }
  const layout = table.properties()[properties.layout];
  if (layout !== undefined && layout !== targetLayout(table)) {
    throw new XTableError(
      'TARGET_CHANGED',
      `Schema, partitioning or name mapping changed in ${store.name}. Verify the edits before a rebuild.`,
    );
  }
  const synced = table.properties()[properties.snapshotId] ?? '';
  let id = currentId(table);
  if (id === synced) {
    return;
  }
  const snapshots = new Map(
    table.metadata.snapshots?.map((snapshot) => [String(snapshot['snapshot-id']), snapshot]),
  );
  while (id !== synced) {
    const snapshot = snapshots.get(id);
    if (snapshot?.summary?.operation !== 'replace') {
      throw new XTableError(
        'TARGET_CHANGED',
        `Snapshot ${id || 'none'} of ${store.name} was not written by a sync. Sync with the rebuild ` +
          'option to discard it and copy the Delta table again',
      );
    }
    snapshots.delete(id);
    id = String(snapshot['parent-snapshot-id'] ?? '');
  }
}

function currentId(table: IcebergTable): string {
  return String(table.currentSnapshot()?.['snapshot-id'] ?? '');
}

/**
 * A restored log can reuse a table ID and version with different deleted rows.
 * Only reuse vectors from the exact snapshot that the mirror published.
 */
export async function verifiedSnapshot(
  delta: DeltaTable,
  state: TargetState,
  store: IcebergStore,
  sourceLocation: string,
): Promise<DeltaTable | undefined> {
  const { sourceId, sourceVersion, fingerprint } = state;
  if (sourceId === delta.metadata.id && sourceVersion !== undefined && sourceVersion > delta.version) {
    throw new XTableError(
      'TARGET_MISMATCH',
      `${store.name} already mirrors Delta version ${sourceVersion}. The source only has version ${delta.version}. Check the source or sync with rebuild to replace the mirror.`,
    );
  }
  // A Delta replacement may assign a new ID. Check the version that the mirror actually read.
  const synced = sourceVersion === delta.version ? delta : await versionIfPresent(delta, sourceVersion);
  if ((synced ?? delta).metadata.id !== sourceId) {
    throw new XTableError(
      'TARGET_MISMATCH',
      `${store.name} was made from another Delta table. Sync with the rebuild option to replace it`,
    );
  }
  if (sourceVersion !== undefined && (!fingerprint || !/^v1:[a-f0-9]{64}:[a-f0-9]{64}$/.test(fingerprint))) {
    throw new XTableError(
      'TARGET_MISMATCH',
      `${store.name} needs a Delta snapshot fingerprint. Sync once with rebuild or choose a new --target.`,
    );
  }
  if (!synced || !fingerprint) {
    return;
  }
  const actual = snapshotFingerprint(synced, sourceLocation);
  if (actual !== fingerprint) {
    // Earlier publications included rounding in the fingerprint. A later
    // typed checkpoint can also have replaced the original millisecond text.
    if (
      !state.metricsVerified &&
      actual.split(':')[1] === fingerprint.split(':')[1] &&
      (snapshotFingerprint(synced, sourceLocation, 'legacy-fingerprint') === fingerprint ||
        (synced.files().some((file) => file.stats_parsed) &&
          snapshotFingerprint(synced, sourceLocation, 'checkpoint-fingerprint') === fingerprint))
    ) {
      return synced;
    }
    // Delta can intentionally omit all statistics on checkpoint. Refresh
    // unverified bounds from the live files without trusting a changed log.
    if (
      actual.split(':')[1] === fingerprint.split(':')[1] &&
      synced.metadata.configuration['delta.checkpoint.writeStatsAsJson']?.toLowerCase() === 'false' &&
      synced.files().every((file) => !file.stats && !file.stats_parsed)
    ) {
      return;
    }
    throw new XTableError(
      'TARGET_MISMATCH',
      `Delta version ${sourceVersion} differs from the snapshot mirrored at ${store.name}. Check the source or sync with rebuild to replace the mirror.`,
    );
  }
  return synced;
}

async function versionIfPresent(
  delta: DeltaTable,
  version: bigint | undefined,
): Promise<DeltaTable | undefined> {
  if (version === undefined || version > delta.version) {
    return;
  }
  try {
    return await delta.atVersion(version);
  } catch (error) {
    if (getDeltaErrorCode(error) === 'VERSION_ERROR') {
      // The log no longer holds this version.
      return;
    }
    throw error;
  }
}
