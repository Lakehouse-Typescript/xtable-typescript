import { realpath } from 'node:fs/promises';
import { getDeltaErrorCode, type DeltaTable } from 'delta-typescript';
import type { IcebergTable } from 'iceberg-typescript/table';
import { deltaStore } from '../delta-store.js';
import type { DeltaStore } from '../delta-store.js';
import type { DeletedRows } from '../deletion-vectors.js';
import { XTableError, countOf, errorMessage, getXTableErrorCode } from '../errors.js';
import { icebergStore } from '../iceberg-store.js';
import type { IcebergStore } from '../iceberg-store.js';
import { stringifyJson } from '../json.js';
import { hasScheme, localPaths } from '../locations.js';
import { assertOriginal } from '../origin.js';
import { checkSyncOptions, retryConflicts } from '../options.js';
import type { Checked } from '../options.js';
import type { DeltaLocation, FileChanges, IcebergLocation, SyncOptions, SyncStatus } from '../types.js';
import { commitActions } from './commit.js';
import type { CommitPlan } from './commit.js';
import { readDeletedRows, writeVectors } from './deletes.js';
import { hasCurrentDeletes, listLiveFiles, planLayout } from './files.js';
import { deltaSchema } from './layout.js';
import { maintainLog } from './maintenance.js';
import { hasExpandedDates } from './partitions.js';
import {
  assertOnlyRewritten,
  assertSameSource,
  commitKey,
  currentSnapshotId,
  layoutKey,
  readMirrorState,
  sourceConfiguration,
} from './target.js';
import type { MirrorState } from './target.js';

export interface IcebergToDeltaOptions extends SyncOptions {
  /** Where to write the Delta log. Defaults to the folder of a local Iceberg table. */
  readonly target?: DeltaLocation;
}

interface IcebergToDeltaDetails extends FileChanges {
  readonly status: SyncStatus;
  /** Iceberg snapshot that the Delta table now shows. Undefined for a table without data. */
  readonly sourceSnapshotId: bigint | undefined;
  /** Version of the Delta table. Undefined for a dry run that would create it. */
  readonly version: bigint | undefined;
}

type Settings = Checked<IcebergToDeltaOptions>;

/** A read-only plan. Version fields describe the target before the proposed changes. */
export type IcebergToDeltaPreview = IcebergToDeltaDetails & { readonly dryRun: true } & (
    | { readonly targetState: 'missing'; readonly version: undefined }
    | { readonly targetState: 'existing'; readonly version: bigint }
  );
export type IcebergToDeltaResult = IcebergToDeltaDetails & { readonly dryRun: false };

/** Makes an Iceberg table readable as a Delta table by writing a Delta log for its files. */
export function syncIcebergToDelta(
  iceberg: IcebergLocation,
  options: IcebergToDeltaOptions & { readonly dryRun: true },
): Promise<IcebergToDeltaPreview>;
export function syncIcebergToDelta(
  iceberg: IcebergLocation,
  options?: IcebergToDeltaOptions & { readonly dryRun?: false },
): Promise<IcebergToDeltaResult>;
export function syncIcebergToDelta(
  iceberg: IcebergLocation,
  options: IcebergToDeltaOptions,
): Promise<IcebergToDeltaResult | IcebergToDeltaPreview>;
export async function syncIcebergToDelta(
  iceberg: IcebergLocation,
  options: IcebergToDeltaOptions = {},
): Promise<IcebergToDeltaResult | IcebergToDeltaPreview> {
  const settings = checkSyncOptions(options);
  const source = icebergStore(iceberg);
  settings.signal?.throwIfAborted();
  const sync = new IcebergToDeltaSync(source, settings);
  const details = await retryConflicts(settings.signal, () => sync.run());
  if (!settings.dryRun) {
    return { ...details, dryRun: false };
  }
  return details.version === undefined
    ? { ...details, dryRun: true, targetState: 'missing', version: undefined }
    : { ...details, dryRun: true, targetState: 'existing', version: details.version };
}

interface SyncPlan extends CommitPlan {
  readonly deleted: ReadonlyMap<string, DeletedRows>;
  readonly schemaChanged: boolean;
  readonly warnings: string[];
}

class IcebergToDeltaSync {
  readonly target: DeltaStore | undefined;

  constructor(
    readonly source: IcebergStore,
    readonly settings: Settings,
  ) {
    this.target = settings.target === undefined ? undefined : deltaStore(settings.target);
  }

  async run(): Promise<IcebergToDeltaDetails> {
    const { dryRun, rebuild, signal } = this.settings;
    const { table, target, delta, state } = await this.#load();
    if (delta && state && !rebuild) {
      assertSameSource(table, state, target);
      await assertOnlyRewritten(delta, state, target);
      if (isUpToDate(table, delta, state) && !hasExpandedDates(delta)) {
        const warnings = dryRun ? [] : await maintainLog(target, delta.version, this.settings, delta);
        return { ...result('up-to-date', table, delta.version), warnings };
      }
    }
    const plan = await this.#plan(table, target, delta, state);
    const status = delta && !rebuild ? 'updated' : 'created';
    if (dryRun) {
      return result(status, table, delta?.version, plan);
    }
    signal?.throwIfAborted();
    const version = await this.#commit(table, target, delta, state, plan);
    plan.warnings.push(...(await maintainLog(target, version, this.settings)));
    return result(status, table, version, plan);
  }

  async #load() {
    if (this.target) {
      const target = this.target;
      const delta = await this.#openTarget(target);
      return { table: await this.#open(), target, delta, state: delta && readMirrorState(delta, target) };
    }
    // Discover the target without trusting a copied table's declared location.
    // A concurrent sync can publish a newer snapshot during discovery.
    const initial = await this.#open();
    const target = deltaStore(await defaultTarget(this.source, initial));
    const delta = await this.#openTarget(target);
    const state = delta && readMirrorState(delta, target);
    if (!delta || (state && !this.settings.rebuild && isUpToDate(initial, delta, state))) {
      return { table: initial, target, delta, state };
    }
    const table = await this.#open();
    if (table.location() !== initial.location()) {
      throw new XTableError('COMMIT_CONFLICT', `${this.source.name} moved during the sync`);
    }
    return { table, target, delta, state };
  }

  async #openTarget(target: DeltaStore): Promise<DeltaTable | undefined> {
    try {
      return await target.openIfPresent();
    } catch (cause) {
      if (!this.settings.rebuild || getDeltaErrorCode(cause) !== 'INVALID_METADATA') {
        throw cause;
      }
      throw new XTableError(
        'CORRUPT_DATA',
        'Cannot verify the Delta mirror at ' +
          target.location +
          ': ' +
          errorMessage(cause) +
          '. ' +
          'The target was left intact. Restore its metadata or sync to a new target with --target.',
        { cause },
      );
    }
  }

  async #open(): Promise<IcebergTable> {
    const table = await this.source.load(this.settings.signal);
    if (!table) {
      throw new XTableError('TABLE_NOT_FOUND', `No Iceberg table at ${this.source.name}`);
    }
    assertOriginal(table.properties(), this.source.name);
    const version = table.metadata['format-version'];
    if (version > 3) {
      throw new XTableError(
        'UNSUPPORTED_FEATURE',
        `${this.source.name} has Iceberg format version ${version}`,
      );
    }
    return table;
  }

  async #plan(
    table: IcebergTable,
    target: DeltaStore,
    delta: DeltaTable | undefined,
    state: MirrorState | undefined,
  ): Promise<SyncPlan> {
    const { rebuild } = this.settings;
    const source = sourceConfiguration(table);
    const files = await listLiveFiles(table, target, delta, this.settings);
    const isChecked = !rebuild && state?.layout === layoutKey(source);
    const layout = await planLayout(table, target, files, isChecked ? delta : undefined, this.settings);
    const live = new Set(files.map(({ path }) => path));
    const external = files.filter(({ path }) => hasScheme(path)).length;
    const schema = deltaSchema(table.schema.fields, layout);
    const added = files.filter(({ active }) => !active);
    const changed = files.filter((file) => file.active && (rebuild || !hasCurrentDeletes(file)));
    const deleted = await readDeletedRows(
      table,
      [...added, ...changed].filter(({ deletes }) => deletes !== undefined).map(({ task }) => task),
      { ...this.settings, io: this.source.io },
    );
    this.settings.signal?.throwIfAborted();
    return {
      schemaChanged: delta !== undefined && delta.metadata.schemaString !== JSON.stringify(schema),
      schema,
      layout,
      added,
      changed,
      deleted,
      unchanged: files.filter((file) => file.active && !rebuild && hasCurrentDeletes(file)),
      removed: delta?.files().filter(({ path }) => !live.has(path)) ?? [],
      warnings:
        external > 0
          ? [`${countOf(external, 'file')} outside of ${target.location}, which Delta reads by absolute path`]
          : [],
    };
  }

  async #commit(
    table: IcebergTable,
    target: DeltaStore,
    delta: DeltaTable | undefined,
    state: MirrorState | undefined,
    plan: SyncPlan,
  ): Promise<bigint> {
    const { key, vectors } = await writeVectors(target, plan.deleted);
    const version = delta ? delta.version + 1n : 0n;
    let bytes: Buffer | undefined;
    try {
      this.settings.signal?.throwIfAborted();
      const dataChange = this.settings.rebuild || !onlyRewritten(table, state?.snapshotId);
      const actions = commitActions({ table, delta, version, plan, vectors, dataChange });
      bytes = Buffer.from(actions.map((action) => `${stringifyJson(action)}\n`).join(''));
      await target.create(commitKey(version), bytes);
    } catch (error) {
      let unused = bytes === undefined;
      if (bytes && getXTableErrorCode(error) === 'COMMIT_CONFLICT') {
        // A storage retry can collide with our own successful write.
        const winner = await target.storage.read(commitKey(version)).catch(() => undefined);
        if (winner && bytes.equals(winner)) {
          return version;
        }
        unused = winner !== undefined;
      }
      // Keep the vector whenever the outcome is still unknown.
      if (key !== undefined && unused) {
        await target.storage.remove?.(key).catch(() => {});
      }
      throw error;
    }
    return version;
  }
}

async function defaultTarget(source: IcebergStore, table: IcebergTable): Promise<string> {
  const [path] = localPaths(table.location());
  if (path === undefined) {
    throw new XTableError(
      'INVALID_ARGUMENT',
      `Pass a target with a storage adapter to write a Delta log to ${table.location()}`,
    );
  }
  if (source.location !== undefined && source.name !== path) {
    // A directory copy still names the old root. Never read its Delta log
    // or publish there unless the caller supplied that target explicitly.
    const actual = await realpath(path).catch(() => undefined);
    if (actual === undefined || actual !== (await realpath(source.name))) {
      throw new XTableError(
        'TARGET_MISMATCH',
        `${source.name} declares ${table.location()} as its Iceberg location. Pass an explicit Delta target.`,
      );
    }
  }
  return path;
}

function isUpToDate(table: IcebergTable, delta: DeltaTable, state: MirrorState): boolean {
  return (
    state.version === delta.version &&
    state.snapshotId === currentSnapshotId(table) &&
    state.layout === layoutKey(sourceConfiguration(table))
  );
}

/** Tells whether every snapshot since the last sync only rewrote files, as a compaction does. */
function onlyRewritten(table: IcebergTable, synced: bigint | undefined): boolean {
  const snapshots = new Map(table.metadata.snapshots?.map((snapshot) => [snapshot['snapshot-id'], snapshot]));
  let snapshot = table.currentSnapshot();
  let remaining = snapshots.size;
  while (snapshot && snapshot['snapshot-id'] !== synced) {
    const parent = snapshot['parent-snapshot-id'];
    if (snapshot.summary?.operation !== 'replace' || parent === undefined || parent === null) {
      return false;
    }
    if (remaining-- === 0) {
      throw new XTableError('CORRUPT_DATA', 'Cycle in the Iceberg snapshot history');
    }
    snapshot = snapshots.get(parent);
  }
  return snapshot !== undefined;
}

function result(
  status: SyncStatus,
  table: IcebergTable,
  version: bigint | undefined,
  plan?: SyncPlan,
): IcebergToDeltaDetails {
  const changed = plan?.changed.length ?? 0;
  return {
    status,
    sourceSnapshotId: table.currentSnapshot()?.['snapshot-id'],
    version,
    filesAdded: (plan?.added.length ?? 0) + (status === 'created' ? changed : 0),
    filesRemoved: plan?.removed.length ?? 0,
    deletesUpdated: status === 'created' ? 0 : changed,
    schemaChanged: plan?.schemaChanged ?? false,
    warnings: plan?.warnings ?? [],
  };
}
