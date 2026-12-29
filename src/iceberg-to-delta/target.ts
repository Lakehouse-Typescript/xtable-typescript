import { createHash } from 'node:crypto';
import type { DeltaTable, Metadata } from 'delta-typescript';
import type { IcebergTable } from 'iceberg-typescript/table';
import type { DeltaStore } from '../delta-store.js';
import { XTableError } from '../errors.js';
import { isRecord, stringifyJson } from '../json.js';
import { readNameMapping } from '../name-mapping.js';
import { sourceFormatProperty } from '../origin.js';

const properties = {
  sourceFormat: sourceFormatProperty,
  sourceId: 'xtable.source.id',
  schemaId: 'xtable.source.schema-id',
  specId: 'xtable.source.spec-id',
  layout: 'xtable.source.layout',
} as const;

/** Transaction identifiers of the Delta log that record the last sync. */
export const transactions = {
  snapshot: 'xtable.source.snapshot-id',
  version: 'xtable.target.version',
  metadata: 'xtable.source.metadata',
  state: 'xtable.target.state',
} as const;

// A bounded locator that survives Delta checkpoints. It narrows the metadata
// log before we open files and check the table UUID, snapshot and full layout.
export function metadataMarker(location: string): bigint {
  return createHash('sha256').update(location).digest().readBigUInt64BE() & 0x7fffffffffffffffn;
}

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

// Catalog serializers can reorder object keys. Field and alias order matter.
function orderedKeys(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(orderedKeys);
  }
  if (!isRecord(value)) {
    return value;
  }
  return Object.fromEntries(
    Object.keys(value)
      .sort()
      .map((key) => [key, orderedKeys(value[key])]),
  );
}

// Restoring metadata and taking another schema or partition edit can reuse
// both IDs at the same snapshot. Include the actual read layout in the pin.
function sourceLayout(table: IcebergTable): string {
  return createHash('sha256')
    .update(
      stringifyJson([
        orderedKeys(table.schema),
        orderedKeys(table.spec()),
        orderedKeys(table.metadata['partition-specs']),
        table.metadata['last-column-id'],
        readNameMapping(table.properties()),
      ]),
    )
    .digest('base64url');
}

export function sourceConfiguration(table: IcebergTable): Record<string, string> {
  return {
    [properties.sourceFormat]: 'ICEBERG',
    [properties.sourceId]: String(table.uuid() ?? ''),
    [properties.schemaId]: String(table.metadata['current-schema-id']),
    [properties.specId]: String(table.spec()['spec-id']),
    // Audit older mirrors once for stale file counts and colliding physical names.
    [properties.layout]: 'v3:' + sourceLayout(table),
  };
}

export function layoutKey(configuration: Readonly<Record<string, string>>): string {
  const ids = [configuration[properties.schemaId], configuration[properties.specId]];
  const layout = configuration[properties.layout];
  // Keep earlier transaction markers verifiable through the first refresh.
  return JSON.stringify(layout === undefined ? ids : [...ids, layout]);
}

// A writer can reuse a transaction app ID while appending unrelated rows.
// Bind the version to the mirror and source snapshot in a separate action
// that survives log compaction and checkpointing.
export function stateMarker(metadata: Metadata, snapshotId: bigint, version: bigint): bigint {
  const { configuration } = metadata;
  const bytes = createHash('sha256')
    .update(
      JSON.stringify([
        metadata.id,
        metadata.schemaString,
        metadata.partitionColumns,
        layoutKey(configuration),
        configuration[properties.sourceId],
        String(snapshotId),
        String(version),
      ]),
    )
    .digest();
  return bytes.readBigUInt64BE() & 0x7fffffffffffffffn;
}

// Older mirrors recorded two transaction IDs. Verify their originating
// commit when the third marker is absent.
async function legacySync(target: DeltaStore, version: bigint, snapshotId: bigint): Promise<boolean> {
  let bytes: Uint8Array;
  try {
    bytes = await target.storage.read(commitKey(version));
  } catch {
    return false;
  }
  const first = Buffer.from(bytes).toString('utf8').split('\n', 1)[0];
  if (!first) {
    return false;
  }
  let action: unknown;
  try {
    action = JSON.parse(first);
  } catch {
    return false;
  }
  const info = isRecord(action) && action['commitInfo'];
  const params = isRecord(info) && info['operationParameters'];
  return (
    isRecord(info) &&
    info['operation'] === 'SYNC' &&
    info['engineInfo'] === 'xtable-typescript' &&
    isRecord(params) &&
    params['source'] === 'ICEBERG' &&
    params['snapshotId'] === String(snapshotId)
  );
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
  if (synced > delta.version) {
    throw new XTableError(
      'TARGET_CHANGED',
      `The sync marker in ${target.location} names version ${synced}, ahead of the current Delta version ${delta.version}. Verify the restored log before a rebuild.`,
    );
  }
  const marker = delta.transactionVersion(transactions.state);
  const valid =
    synced >= 0n &&
    state.snapshotId !== undefined &&
    (marker === undefined
      ? await legacySync(target, synced, state.snapshotId)
      : marker === stateMarker(delta.metadata, state.snapshotId, synced));
  if (!valid) {
    throw new XTableError(
      'TARGET_CHANGED',
      `The sync markers in ${target.location} disagree. Verify the Delta history before a rebuild.`,
    );
  }
  for (let version = synced + 1n; version <= delta.version; version++) {
    if (!(await keepsRows(target, version))) {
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
