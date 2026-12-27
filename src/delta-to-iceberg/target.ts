import { getDeltaErrorCode } from 'delta-typescript';
import type { DeltaTable } from 'delta-typescript';
import type { IcebergTable } from 'iceberg-typescript/table';
import { XTableError } from '../errors.js';
import type { IcebergStore } from '../iceberg-store.js';
import { sourceFormatProperty } from '../origin.js';

const properties = {
  sourceFormat: sourceFormatProperty,
  sourceId: 'xtable.source.id',
  sourceVersion: 'xtable.source.version',
  snapshotId: 'xtable.target.snapshot-id',
} as const;

/** What the last sync recorded in the Iceberg table. */
export interface TargetState {
  readonly sourceId: string;
  /** Undefined when the table was created but never filled. */
  readonly sourceVersion: bigint | undefined;
  /** Maintenance rewrote files after the last sync without changing rows. */
  readonly rewritten: boolean;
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

export function syncProperties(
  delta: DeltaTable,
  table: IcebergTable<string | undefined>,
): Record<string, string> {
  const snapshot = table.currentSnapshot();
  return {
    [properties.sourceId]: delta.metadata.id,
    [properties.sourceVersion]: String(delta.version),
    [properties.snapshotId]: snapshot ? String(snapshot['snapshot-id']) : '',
  };
}

export function snapshotSummary(delta: DeltaTable): Record<string, string> {
  return {
    [properties.sourceFormat]: 'DELTA',
    [properties.sourceVersion]: String(delta.version),
  };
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
    rewritten: (values[properties.snapshotId] ?? '') !== currentId(table),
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
    id = String(snapshot['parent-snapshot-id'] ?? '');
  }
}

function currentId(table: IcebergTable): string {
  return String(table.currentSnapshot()?.['snapshot-id'] ?? '');
}

/**
 * Tells whether the Iceberg table was made from this Delta table. Replacing a Delta table can give
 * it a new ID, but the version of the last sync still carries the old one.
 */
export async function assertSameSource(
  delta: DeltaTable,
  state: TargetState,
  store: IcebergStore,
): Promise<void> {
  if (state.sourceId === delta.metadata.id) {
    if (state.sourceVersion !== undefined && state.sourceVersion > delta.version) {
      throw new XTableError(
        'TARGET_MISMATCH',
        `${store.name} already mirrors Delta version ${state.sourceVersion}. The source only has version ${delta.version}. Check the source or sync with rebuild to replace the mirror.`,
      );
    }
    return;
  }
  const synced = await versionIfPresent(delta, state.sourceVersion);
  if (synced?.metadata.id !== state.sourceId) {
    throw new XTableError(
      'TARGET_MISMATCH',
      `${store.name} was made from another Delta table. Sync with the rebuild option to replace it`,
    );
  }
}

export async function versionIfPresent(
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
