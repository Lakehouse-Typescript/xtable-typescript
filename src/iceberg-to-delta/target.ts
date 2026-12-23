import type { DeltaTable } from 'delta-typescript';
import type { IcebergTable } from 'iceberg-typescript/table';
import type { DeltaStore } from '../delta-store.js';
import { XTableError } from '../errors.js';
import { isRecord } from '../json.js';
import { sourceFormatProperty } from '../origin.js';

const properties = {
  sourceFormat: sourceFormatProperty,
  sourceId: 'xtable.source.id',
  schemaId: 'xtable.source.schema-id',
  specId: 'xtable.source.spec-id',
} as const;

/** Transaction identifiers of the Delta log that record the last sync. */
export const transactions = {
  snapshot: 'xtable.source.snapshot-id',
  version: 'xtable.target.version',
} as const;

/** Snapshot ID that stands for a table without data. */
const noSnapshot = -1n;

export function currentSnapshotId(table: IcebergTable): bigint {
  return table.currentSnapshot()?.['snapshot-id'] ?? noSnapshot;
}

export interface MirrorState {
  readonly sourceId: string | undefined;
  readonly snapshotId: bigint | undefined;
  /** Delta version that the last sync wrote. */
  readonly version: bigint | undefined;
  /** Schema and partitioning of the Iceberg table at the last sync. */
  readonly layout: string;
}

export function sourceConfiguration(table: IcebergTable): Record<string, string> {
  return {
    [properties.sourceFormat]: 'ICEBERG',
    [properties.sourceId]: String(table.uuid() ?? ''),
    [properties.schemaId]: String(table.metadata['current-schema-id']),
    [properties.specId]: String(table.spec()['spec-id']),
  };
}

export function layoutKey(configuration: Readonly<Record<string, string>>): string {
  return JSON.stringify([configuration[properties.schemaId], configuration[properties.specId]]);
}

export function readMirrorState(delta: DeltaTable, target: DeltaStore): MirrorState {
  const { configuration } = delta.metadata;
  if (configuration[properties.sourceFormat] !== 'ICEBERG') {
    throw new XTableError(
      'TARGET_MISMATCH',
      `${target.location} holds a Delta table of its own, not a copy of an Iceberg table`,
    );
  }
  return {
    sourceId: configuration[properties.sourceId],
    snapshotId: delta.transactionVersion(transactions.snapshot),
    version: delta.transactionVersion(transactions.version),
    layout: layoutKey(configuration),
  };
}

export function assertSameSource(table: IcebergTable, state: MirrorState, target: DeltaStore): void {
  if (state.sourceId !== String(table.uuid() ?? '')) {
    throw new XTableError(
      'TARGET_MISMATCH',
      `${target.location} was made from another Iceberg table. Sync with the rebuild option to replace it`,
    );
  }
}

/** Refuses a table with rows that another writer added or removed after the last sync. */
export async function assertOnlyRewritten(
  delta: DeltaTable,
  state: MirrorState,
  target: DeltaStore,
): Promise<void> {
  const synced = state.version ?? -1n;
  for (let version = synced + 1n; version <= delta.version; version++) {
    if (synced < 0n || !(await keepsRows(target, version))) {
      throw new XTableError(
        'TARGET_CHANGED',
        `Version ${version} of ${target.location} was not written by a sync. Sync with the rebuild ` +
          'option to discard it and copy the Iceberg table again',
      );
    }
  }
}

/** Tells whether a commit only rewrote files, such as the ones that OPTIMIZE makes. */
async function keepsRows(target: DeltaStore, version: bigint): Promise<boolean> {
  let text: string;
  try {
    text = Buffer.from(await target.storage.read(commitKey(version))).toString('utf8');
  } catch {
    // Without the commit nobody can tell what it did.
    return false;
  }
  return text
    .split('\n')
    .filter((line) => line.trim() !== '')
    .map((line): unknown => JSON.parse(line))
    .every((action) => {
      if (!isRecord(action) || 'metaData' in action || 'protocol' in action) {
        return false;
      }
      const file = action['add'] ?? action['remove'];
      return !isRecord(file) || file['dataChange'] === false;
    });
}

export function commitKey(version: bigint): string {
  return `_delta_log/${String(version).padStart(20, '0')}.json`;
}
