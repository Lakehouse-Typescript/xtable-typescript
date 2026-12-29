import { getDeltaErrorCode, openTable, type DeltaTable } from 'delta-typescript';
import { IcebergTable } from 'iceberg-typescript/table';
import { deltaStore, type DeltaStore } from './delta-store.js';
import {
  assertOnlyRewritten as checkIcebergChanges,
  readTargetState,
  verifiedSnapshot,
} from './delta-to-iceberg/target.js';
import { XTableError, defined } from './errors.js';
import { icebergStore, type IcebergStore } from './iceberg-store.js';
import {
  assertOnlyRewritten as checkDeltaChanges,
  assertSameSource,
  currentSnapshotId,
  layoutKey,
  metadataMarker,
  transactions,
  readMirrorState,
  type MirrorState,
  sourceConfiguration,
} from './iceberg-to-delta/target.js';
import { sourceFormatProperty } from './origin.js';
import type { DeltaLocation, IcebergLocation } from './types.js';

/** A JSON-safe receipt. A schema change can keep the same Iceberg snapshot ID. */
export interface MirrorPin {
  readonly sourceFormat: 'DELTA' | 'ICEBERG';
  readonly deltaTableId: string;
  readonly deltaVersion: string;
  readonly icebergTableId: string;
  readonly icebergMetadataLocation: string;
  readonly icebergSnapshotId: string | null;
  readonly icebergSchemaId: number;
}

export interface MirrorPair {
  readonly pin: MirrorPin;
  /** A Delta reader fixed at the published version. */
  readonly delta: DeltaTable;
  /** The matching Iceberg metadata, including the schema at publication. */
  readonly iceberg: IcebergTable;
}

export type OpenMirrorPairOptions = {
  readonly delta: DeltaLocation;
  readonly iceberg: IcebergLocation;
  readonly signal?: AbortSignal;
} &
  /** Follow the mirror or select an exact Delta version in either sync direction. */
  (
    | { readonly deltaVersion?: bigint | number; readonly pin?: never }
    /** Reopen a previous pair using its original metadata file. */
    | { readonly pin: MirrorPin; readonly deltaVersion?: never }
  );

function versionOf(value: unknown): bigint {
  if (
    (typeof value !== 'bigint' && (typeof value !== 'number' || !Number.isSafeInteger(value))) ||
    value < 0 ||
    value > 9223372036854775807n
  ) {
    throw new XTableError(
      'INVALID_ARGUMENT',
      'Supply a nonnegative Delta version as a safe integer or bigint',
    );
  }
  return BigInt(value);
}

function decimal(value: unknown): value is string {
  return (
    typeof value === 'string' && /^(?:0|[1-9]\d{0,18})$/.test(value) && BigInt(value) <= 9223372036854775807n
  );
}

function checkPin(pin: MirrorPin): void {
  if (
    !['DELTA', 'ICEBERG'].includes(pin.sourceFormat) ||
    ![pin.deltaTableId, pin.icebergTableId, pin.icebergMetadataLocation].every(
      (x) => typeof x === 'string' && x.length > 0,
    ) ||
    !decimal(pin.deltaVersion) ||
    (pin.icebergSnapshotId !== null && !decimal(pin.icebergSnapshotId)) ||
    !Number.isSafeInteger(pin.icebergSchemaId) ||
    pin.icebergSchemaId < 0
  ) {
    throw new XTableError('INVALID_ARGUMENT', 'Supply a complete mirror pin from openMirrorPair');
  }
}

function unavailable(version: bigint): XTableError {
  return new XTableError(
    'VERSION_UNAVAILABLE',
    `Delta version ${version} has no matching retained Iceberg publication`,
  );
}

async function readDelta(store: DeltaStore, version: bigint | undefined): Promise<DeltaTable> {
  if (version === undefined) {
    return store.open();
  }
  try {
    return await openTable(store.storage, { version });
  } catch (cause) {
    if (getDeltaErrorCode(cause) !== 'VERSION_ERROR') {
      throw cause;
    }
    throw new XTableError(
      'VERSION_UNAVAILABLE',
      `Cannot open Delta version ${version} at ${store.location}`,
      { cause },
    );
  }
}

// Only follow files recorded by this table. Replaying a pin uses one direct
// metadata read, regardless of its position in the retained history.
async function* revisions(
  store: IcebergStore,
  head: IcebergTable,
  pin: MirrorPin | undefined,
  marker: bigint | undefined,
  signal: AbortSignal | undefined,
) {
  const wanted = pin?.icebergMetadataLocation;
  const matches = (location: string) =>
    (wanted === undefined || location === wanted) &&
    (marker === undefined || metadataMarker(location) === marker);
  if (matches(head.metadataLocation)) {
    yield head;
    if (wanted !== undefined) {
      return;
    }
  }
  const history = head.metadata['metadata-log'] ?? [];
  const seen = new Set([head.metadataLocation]);
  for (let i = history.length - 1; i >= 0; i--) {
    signal?.throwIfAborted();
    const location = defined(history[i], 'metadata log entry')['metadata-file'];
    if (seen.has(location) || !matches(location)) {
      continue;
    }
    seen.add(location);
    let bytes: Uint8Array;
    try {
      bytes = await store.io.read(location, signal);
    } catch (cause) {
      signal?.throwIfAborted();
      if ((cause as NodeJS.ErrnoException)?.code === 'ENOENT') {
        continue;
      }
      throw new XTableError('UNREADABLE_FILE', `Cannot read Iceberg metadata at ${location}`, { cause });
    }
    signal?.throwIfAborted();
    const table = IcebergTable.fromMetadataJson(bytes, location, store.io);
    if (table.uuid() !== head.uuid()) {
      continue;
    }
    yield table;
    if (wanted !== undefined) {
      return;
    }
  }
}

function receipt(
  sourceFormat: MirrorPin['sourceFormat'],
  delta: DeltaTable,
  iceberg: IcebergTable,
): MirrorPin {
  const id = iceberg.uuid();
  if (!id) {
    throw new XTableError('UNSUPPORTED_FEATURE', 'A mirror pin requires an Iceberg table UUID');
  }
  return Object.freeze({
    sourceFormat,
    deltaTableId: delta.metadata.id,
    deltaVersion: String(delta.version),
    icebergTableId: id,
    icebergMetadataLocation: iceberg.metadataLocation,
    icebergSnapshotId: iceberg.currentSnapshot()?.['snapshot-id'].toString() ?? null,
    icebergSchemaId: iceberg.metadata['current-schema-id'] ?? 0,
  });
}

function selection(options: OpenMirrorPairOptions) {
  if (options.pin === undefined) {
    return {
      pin: undefined,
      requested: options.deltaVersion === undefined ? undefined : versionOf(options.deltaVersion),
    };
  }
  const pin = { ...options.pin };
  checkPin(pin);
  if (options.deltaVersion !== undefined) {
    throw new XTableError('INVALID_ARGUMENT', 'Choose either pin or deltaVersion');
  }
  return { pin, requested: BigInt(pin.deltaVersion) };
}

function direction(head: IcebergTable, store: IcebergStore, pin?: MirrorPin): MirrorPin['sourceFormat'] {
  const origin = head.properties()[sourceFormatProperty];
  if (origin !== undefined && origin !== 'DELTA') {
    throw new XTableError('TARGET_MISMATCH', `${store.name} is a mirror of ${origin}`);
  }
  const sourceFormat = origin === 'DELTA' ? 'DELTA' : 'ICEBERG';
  if (pin && (head.uuid() !== pin.icebergTableId || sourceFormat !== pin.sourceFormat)) {
    throw new XTableError('TARGET_MISMATCH', 'The pin belongs to another Iceberg table or sync direction');
  }
  return sourceFormat;
}

async function matchesPublication(
  iceberg: IcebergTable,
  delta: DeltaTable,
  store: IcebergStore,
  location: string,
  state: MirrorState | undefined,
): Promise<boolean> {
  const origin = iceberg.properties()[sourceFormatProperty];
  if (state) {
    return (
      origin === undefined &&
      currentSnapshotId(iceberg) === state.snapshotId &&
      layoutKey(sourceConfiguration(iceberg)) === state.layout
    );
  }
  if (origin !== 'DELTA') {
    return false;
  }
  const revision = readTargetState(iceberg, store);
  if (revision.sourceVersion !== delta.version || revision.sourceId !== delta.metadata.id) {
    return false;
  }
  checkIcebergChanges(iceberg, store);
  if (!(await verifiedSnapshot(delta, revision, store, location))) {
    throw unavailable(delta.version);
  }
  return true;
}

async function publication(
  store: IcebergStore,
  log: DeltaStore,
  head: IcebergTable,
  pin: MirrorPin | undefined,
  requested: bigint | undefined,
  signal?: AbortSignal,
) {
  const sourceFormat = direction(head, store, pin);
  const target = sourceFormat === 'DELTA' ? readTargetState(head, store) : undefined;
  if (target && target.sourceVersion === undefined) {
    throw new XTableError('TARGET_CHANGED', 'The Iceberg mirror has no completed sync');
  }
  const delta = await readDelta(log, requested ?? target?.sourceVersion);
  signal?.throwIfAborted();
  if ((pin && pin.deltaTableId !== delta.metadata.id) || (target && target.sourceId !== delta.metadata.id)) {
    throw new XTableError('TARGET_MISMATCH', 'The publication belongs to a different Delta table');
  }
  const state = target ? undefined : readMirrorState(delta, log);
  if (state) {
    assertSameSource(head, state, log);
    await checkDeltaChanges(delta, state, log);
    signal?.throwIfAborted();
  }
  return { sourceFormat, delta, state };
}

/**
 * Open both readers at one published revision. The Delta version is the lookup
 * key even when Delta is the mirror. Omit it to follow the mirror's last sync.
 */
export async function openMirrorPair(options: OpenMirrorPairOptions): Promise<MirrorPair> {
  const { signal } = options;
  signal?.throwIfAborted();
  const { pin, requested } = selection(options);
  const store = icebergStore(options.iceberg);
  const log = deltaStore(options.delta);
  const head = await store.load(signal);
  signal?.throwIfAborted();
  if (!head) {
    throw new XTableError('TABLE_NOT_FOUND', `No Iceberg table at ${store.name}`);
  }
  const { sourceFormat, delta, state } = await publication(store, log, head, pin, requested, signal);
  const retained = new Set(head.metadata.snapshots?.map((s) => s['snapshot-id']));
  if (state?.snapshotId !== undefined && state.snapshotId !== -1n && !retained.has(state.snapshotId)) {
    throw unavailable(delta.version);
  }
  const marker = state ? delta.transactionVersion(transactions.metadata) : undefined;
  for await (const iceberg of revisions(store, head, pin, marker, signal)) {
    const snapshot = iceberg.currentSnapshot();
    if (snapshot && !retained.has(snapshot['snapshot-id'])) {
      continue;
    }
    if (!(await matchesPublication(iceberg, delta, store, log.location, state))) {
      continue;
    }
    signal?.throwIfAborted();
    const result = receipt(sourceFormat, delta, iceberg);
    if (pin && (Object.keys(result) as (keyof MirrorPin)[]).some((k) => result[k] !== pin[k])) {
      throw new XTableError('TARGET_MISMATCH', 'The retained publication differs from the supplied pin');
    }
    return { pin: result, delta, iceberg };
  }
  throw unavailable(delta.version);
}
