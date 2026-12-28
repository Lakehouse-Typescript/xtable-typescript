import { icebergPreviewState, type IcebergPreviewState } from '../iceberg-preview.js';
import { join } from 'node:path';
import type { DeltaTable } from 'delta-typescript';
import { getIcebergErrorCode } from 'iceberg-typescript';
import type { SchemaInput } from 'iceberg-typescript/metadata';
import type { DeleteFileReference, FileDelta, FileScanTask, IcebergTable } from 'iceberg-typescript/table';
import { XTableError, countOf, defined, errorMessage, getXTableErrorCode } from '../errors.js';
import {
  dataFolder,
  icebergFolder,
  icebergStore,
  isIcebergConflict,
  needsTransaction,
} from '../iceberg-store.js';
import type { IcebergStore, TableChange, TableDefinition } from '../iceberg-store.js';
import { pathWithin, resolvedDirectory } from '../locations.js';
import { parseInterval } from '../intervals.js';
import { nameMappingProperty, readNameMapping } from '../name-mapping.js';
import { assertOriginal } from '../origin.js';
import { checkSyncOptions, retryConflicts } from '../options.js';
import type { Checked } from '../options.js';
import type { DeltaLocation, FileChanges, IcebergLocation, SyncOptions, SyncStatus } from '../types.js';
import { isLocalTime } from '../values.js';
import { writeDeletes } from './deletes.js';
import { describeFile, filePartition, planDeletes, planFiles, prepareFiles } from './files.js';
import type { DeletePlan, FilePlan, PreparedFile, PreparedFiles, SpecFields } from './files.js';
import { trimHistory } from './history.js';
import { planSchema, sameFields } from './schema.js';
import type { SchemaPlan } from './schema.js';
import { deltaStore } from '../delta-store.js';
import type { DeltaStore } from '../delta-store.js';
import {
  assertOnlyRewritten,
  assertSameSource,
  creationProperties,
  readTargetState,
  snapshotSummary,
  syncProperties,
  versionIfPresent,
} from './target.js';
import type { TargetState } from './target.js';

export interface DeltaToIcebergOptions extends SyncOptions {
  /** Where to keep the Iceberg table. Defaults to `_iceberg` inside a local Delta table. */
  readonly target?: IcebergLocation;
  /**
   * Iceberg format version. Defaults to 3 for a Delta table with deletion vectors or variant
   * columns and to 2 otherwise. Version 2 stores deleted rows in position delete files.
   */
  readonly formatVersion?: 2 | 3;
  /**
   * How long earlier snapshots stay readable, in milliseconds. Defaults to the time that Delta
   * keeps removed data files, which is seven days unless the table changes it.
   */
  readonly historyRetentionMs?: number;
}

interface DeltaToIcebergDetails extends FileChanges {
  readonly status: SyncStatus;
  /** Delta version that the Iceberg table now shows. */
  readonly sourceVersion: bigint;
  /** Undefined for a table without data and for a dry run that would create it. */
  readonly snapshotId: bigint | undefined;
  readonly formatVersion: 2 | 3;
  /** Undefined for a dry run that would create the table. */
  readonly metadataLocation: string | undefined;
}

type Settings = Checked<DeltaToIcebergOptions>;

const week = 604_800_000;

/** A read-only plan. Version fields describe the target before the proposed changes. */
export type DeltaToIcebergPreview = DeltaToIcebergDetails & IcebergPreviewState;
export type DeltaToIcebergResult = DeltaToIcebergDetails & { readonly dryRun: false };

/** Makes a Delta table readable as an Iceberg table by writing Iceberg metadata for its files. */
export function syncDeltaToIceberg(
  delta: DeltaLocation,
  options: DeltaToIcebergOptions & { readonly dryRun: true },
): Promise<DeltaToIcebergPreview>;
export function syncDeltaToIceberg(
  delta: DeltaLocation,
  options?: DeltaToIcebergOptions & { readonly dryRun?: false },
): Promise<DeltaToIcebergResult>;
export function syncDeltaToIceberg(
  delta: DeltaLocation,
  options: DeltaToIcebergOptions,
): Promise<DeltaToIcebergResult | DeltaToIcebergPreview>;
export async function syncDeltaToIceberg(
  delta: DeltaLocation,
  options: DeltaToIcebergOptions = {},
): Promise<DeltaToIcebergResult | DeltaToIcebergPreview> {
  const settings = checkOptions(options);
  const source = deltaStore(delta);
  const store = icebergStore(options.target ?? defaultTarget(source));
  await assertSeparate(source, store);
  const sync = new DeltaToIcebergSync(source, store, settings);
  const details = await retryConflicts(settings.signal, () => sync.run());
  if (!settings.dryRun) {
    return { ...details, dryRun: false };
  }
  return { ...details, ...icebergPreviewState(details.metadataLocation) };
}

function checkOptions(options: DeltaToIcebergOptions): Settings {
  const { formatVersion, historyRetentionMs = 0 } = options;
  if (formatVersion !== undefined && formatVersion !== 2 && formatVersion !== 3) {
    throw new XTableError('INVALID_ARGUMENT', 'formatVersion must be 2 or 3');
  }
  if (!Number.isFinite(historyRetentionMs) || historyRetentionMs < 0) {
    throw new XTableError('INVALID_ARGUMENT', 'historyRetentionMs must be zero or more milliseconds');
  }
  return checkSyncOptions(options);
}

function defaultTarget({ directory }: DeltaStore): string {
  if (directory === undefined) {
    throw new XTableError('INVALID_ARGUMENT', 'A Delta table in object storage needs a catalog target');
  }
  return join(directory, icebergFolder);
}

/** Refuses a target directory where one table would delete files of the other. */
async function assertSeparate(source: DeltaStore, store: IcebergStore): Promise<void> {
  if (source.directory === undefined || !('directory' in store) || typeof store.directory !== 'string') {
    return;
  }
  const [root, target] = await Promise.all([
    resolvedDirectory(source.directory),
    resolvedDirectory(store.directory),
  ]);
  const inside = pathWithin(root, target);
  const around = pathWithin(target, root);
  if (around !== undefined || (inside !== undefined && !/^_(?!delta_log)/.test(inside))) {
    throw new XTableError(
      'INVALID_ARGUMENT',
      `Keep the Iceberg table outside of ${source.directory} or in a folder there that starts with '_'`,
    );
  }
}

interface SyncPlan {
  /** The layout whose column IDs the next snapshot can reuse. */
  readonly priorLayout: IcebergTable | undefined;
  readonly schema: SchemaPlan;
  readonly formatVersion: 2 | 3;
  readonly repartitioned: boolean;
  readonly schemaChanged: boolean;
  readonly files: FilePlan;
  readonly added: readonly PreparedFile[];
  readonly deletes: DeletePlan;
  readonly warnings: readonly string[];
}

interface TrimmedTable {
  readonly table: IcebergTable;
  readonly warnings: readonly string[];
}

class DeltaToIcebergSync {
  constructor(
    readonly source: DeltaStore,
    readonly store: IcebergStore,
    readonly settings: Settings,
  ) {}

  async run(): Promise<DeltaToIcebergDetails> {
    const { dryRun, signal, rebuild } = this.settings;
    // Load the target first so a concurrent sync cannot move it ahead of our source read.
    const loaded = await this.store.load(signal).catch((cause: unknown) => {
      if (!rebuild || getIcebergErrorCode(cause) !== 'INVALID_METADATA') {
        throw cause;
      }
      throw new XTableError(
        'CORRUPT_DATA',
        `Cannot verify the Iceberg mirror at ${this.store.name}: ${errorMessage(cause)}. ` +
          'The target was left intact. Restore its metadata or sync to a new target with --target.',
        { cause },
      );
    });
    const table = rebuild ? undefined : loaded;
    // Only a table that a sync made can be made again.
    const replacing = loaded && rebuild ? readTargetState(loaded, this.store) : undefined;
    if (replacing && this.store.catalog && !this.store.catalog.replaceTransaction) {
      throw needsTransaction(this.store.name);
    }
    const delta = await this.source.open();
    assertOriginal(delta.metadata.configuration, this.source.location);
    const state = table && (await this.#checkTarget(table, delta));
    const formatVersion = this.#formatVersion(delta, this.store.catalog ? loaded : table);
    if (
      table?.metadata['format-version'] === formatVersion &&
      state?.sourceVersion === delta.version &&
      !state.rewritten
    ) {
      const trimmed = dryRun ? { table, warnings: [] } : await this.#trim(table, delta);
      return result('up-to-date', delta, trimmed.table, { formatVersion, warnings: trimmed.warnings });
    }
    const layout = this.store.catalog && replacing?.sourceId === delta.metadata.id ? loaded : table;
    const plan = await this.#plan(delta, layout, state, formatVersion);
    const status = state?.sourceVersion === undefined ? 'created' : 'updated';
    if (dryRun) {
      return result(status, delta, loaded, plan);
    }
    const committed = await this.#commit(delta, loaded, plan);
    const trimmed = await this.#trim(committed, delta);
    return result(status, delta, trimmed.table, {
      ...plan,
      warnings: [...plan.warnings, ...trimmed.warnings],
    });
  }

  async #checkTarget(table: IcebergTable, delta: DeltaTable): Promise<TargetState> {
    const state = readTargetState(table, this.store);
    assertOnlyRewritten(table, this.store);
    await assertSameSource(delta, state, this.store);
    if (this.store.location !== undefined && table.location() !== this.store.location) {
      throw new XTableError(
        'TARGET_MISMATCH',
        `${this.store.name} was made at ${table.location()}. Sync with the rebuild option to make it here`,
      );
    }
    return state;
  }

  async #plan(
    delta: DeltaTable,
    table: IcebergTable | undefined,
    state: TargetState | undefined,
    formatVersion: 2 | 3,
  ): Promise<SyncPlan> {
    const existing = table && {
      fields: table.schema.fields,
      lastColumnId: table.metadata['last-column-id'],
      mapping: readNameMapping(table.properties()),
    };
    const schema = planSchema(delta, existing, formatVersion);
    const repartitioned = table !== undefined && !partitionsMatch(table, schema);
    // A replacement starts with an empty snapshot, even when it keeps the old layout.
    const files = await planFiles(
      this.source,
      delta,
      this.settings.rebuild ? undefined : table,
      repartitioned,
      schema,
    );
    const synced = () =>
      state?.rewritten ? Promise.resolve(undefined) : versionIfPresent(delta, state?.sourceVersion);
    const deletes = await planDeletes(this.source, files, synced, {
      ...this.settings,
      formatVersion,
      io: this.store.io,
    });
    const added = [...files.added, ...deletes.restored];
    const prepared = await this.#prepare({ ...files, added }, schema, table);
    return {
      priorLayout: table,
      schema: { ...schema, mapping: prepared.mapping },
      formatVersion,
      repartitioned,
      schemaChanged: table !== undefined && !sameFields(table.schema.fields, schema.fields),
      files,
      added: prepared.files,
      deletes,
      warnings: fileWarnings(prepared, schema),
    };
  }

  async #prepare(
    files: FilePlan,
    schema: SchemaPlan,
    table: IcebergTable | undefined,
  ): Promise<PreparedFiles> {
    try {
      const prepared = await prepareFiles(this.source, files.added, schema, this.settings);
      if (schema.replaced) {
        await prepareFiles(this.source, files.kept, schema, this.settings);
      }
      return prepared;
    } catch (error) {
      if (table && schema.renumbered && getXTableErrorCode(error) === 'UNREADABLE_FILE') {
        throw new XTableError(
          'TARGET_MISMATCH',
          `${this.store.name} has other field IDs than Delta. Sync with the rebuild option to build it again`,
          { cause: error },
        );
      }
      throw error;
    }
  }

  #formatVersion(delta: DeltaTable, table: IcebergTable | undefined): 2 | 3 {
    const requested = this.settings.formatVersion;
    if (!table) {
      const features = delta.protocol.readerFeatures ?? [];
      return requested ?? (features.some((name) => /^(?:deletionVectors|variantType)/.test(name)) ? 3 : 2);
    }
    const current = table.metadata['format-version'] >= 3 ? 3 : 2;
    if (requested !== undefined && requested < current) {
      if (this.store.location === undefined) {
        throw new XTableError(
          'UNSUPPORTED_FEATURE',
          `${this.store.name} uses Iceberg v${current}. Choose a new --target for format version ${requested}`,
        );
      }
      throw new XTableError(
        'INVALID_ARGUMENT',
        `${this.store.name} has format version ${current}. Sync with the rebuild option to lower it`,
      );
    }
    return requested ?? current;
  }

  #definition(delta: DeltaTable, { schema, formatVersion, priorLayout }: SyncPlan): TableDefinition {
    const { properties, ...placement } = this.store.placement(this.source.location);
    // Catalog replacement assigns IDs by name. Start from the known layout and
    // apply renames by ID inside the transaction before writing the new files.
    const spec = priorLayout?.spec();
    return {
      ...placement,
      schema: priorLayout?.schema ?? icebergSchema(schema),
      partitionSpec: {
        'spec-id': spec?.['spec-id'] ?? 0,
        fields:
          spec?.fields.map((field) => ({ ...field })) ??
          schema.partitionFields.map(({ id, name }, index) => ({
            'field-id': 1000 + index,
            'source-id': id,
            name,
            transform: 'identity',
          })),
      },
      formatVersion,
      properties: {
        ...properties,
        ...creationProperties(delta),
        [nameMappingProperty]: JSON.stringify(schema.mapping),
      },
    };
  }

  async #commit(delta: DeltaTable, base: IcebergTable | undefined, plan: SyncPlan): Promise<IcebergTable> {
    const written: string[] = [];
    try {
      const { signal } = this.settings;
      const work = async (change: TableChange) => {
        await applyLayout(change, plan);
        if (plan.schemaChanged && !sameFields(change.table.schema.fields, plan.schema.fields)) {
          throw new XTableError(
            'UNSUPPORTED_FEATURE',
            'The updated field IDs differ from the source. Choose a new --target.',
          );
        }
        await this.#applyFiles(change, delta, plan, written);
        await change.updateProperties(syncProperties(delta, change.table));
      };
      if (!base || this.settings.rebuild) {
        return await this.store.publish(this.#definition(delta, plan), base, work, signal);
      }
      return await this.store.change(base, work, signal);
    } catch (error) {
      // A catalog may already reference these files after a lost reply and retry.
      if (!this.store.catalog && getXTableErrorCode(error) === 'COMMIT_CONFLICT') {
        await Promise.allSettled(written.map((path) => this.store.io.delete(path)));
      }
      throw error;
    }
  }

  async #applyFiles(
    change: TableChange,
    delta: DeltaTable,
    plan: SyncPlan,
    written: string[],
  ): Promise<void> {
    const { schema, formatVersion, added, deletes } = plan;
    const { table } = change;
    const spec = table.spec();
    const specId = spec['spec-id'];
    const specFields: SpecFields = new Map(
      spec.fields.flatMap(({ 'source-id': id, name }) => (id === undefined ? [] : [[id, name] as const])),
    );
    const addDeleteFiles = await writeDeletes(
      deletes.replaced.map((file) => ({
        path: file.location,
        partition: filePartition(schema, specFields, file),
        specId,
        rows: file.rows,
      })),
      { ...this.settings, io: this.store.io, folder: dataFolder(table), formatVersion },
    );
    const deletePaths = new Set<string>();
    for (const file of addDeleteFiles) {
      deletePaths.add(file.path);
    }
    for (const path of deletePaths) {
      written.push(path);
    }
    const { first, last } = planRemovals(plan);
    await this.#rowDelta(change, first, { 'xtable.partial': 'true' });
    await this.#rowDelta(
      change,
      {
        addDataFiles: added.map((file) =>
          describeFile(file, filePartition(schema, specFields, file), specId),
        ),
        addDeleteFiles,
        ...last,
      },
      snapshotSummary(delta),
    );
  }

  async #rowDelta(change: TableChange, files: FileDelta, summary: Record<string, string>): Promise<void> {
    if (Object.values(files).some((list) => list.length > 0)) {
      await change.rowDelta(files, {
        expectedSnapshotId: change.table.currentSnapshot()?.['snapshot-id'] ?? null,
        retries: 0,
        trustFileMetadata: true,
        allowMissingWriteDefaults: true,
        snapshotSummary: summary,
      });
    }
  }

  /** The sync is already published here, so a failure becomes a warning. */
  async #trim(table: IcebergTable, delta: DeltaTable): Promise<TrimmedTable> {
    const kept = parseInterval(delta.metadata.configuration['delta.deletedFileRetentionDuration']);
    const retentionMs = this.settings.historyRetentionMs ?? kept ?? week;
    try {
      const trimmed = await trimHistory(table, this.store, { ...this.settings, retentionMs });
      return { table: trimmed, warnings: [] };
    } catch (error) {
      this.settings.signal?.throwIfAborted();
      // Another sync that changes the table at this moment also trims it.
      const warnings = isIcebergConflict(error) ? [] : [`Old snapshots remain: ${errorMessage(error)}`];
      return { table, warnings };
    }
  }
}

function fileWarnings({ files, int96 }: PreparedFiles, { partitionFields }: SchemaPlan): string[] {
  const times = partitionFields.filter(({ type }) => type === 'timestamptz');
  const local = files.filter(({ add }) =>
    times.some(({ storageName }) => isLocalTime(add.partitionValues[storageName])),
  ).length;
  return [
    ...(int96 > 0
      ? [`${countOf(int96, 'file')} with INT96 timestamps, which some Iceberg readers do not support`]
      : []),
    ...(local > 0
      ? [`${countOf(local, 'file')} with partition times that name no time zone, read here as UTC`]
      : []),
    ...partitionFields
      .filter(({ type }) => type === 'double' || type === 'float')
      .map(
        ({ name, type }) =>
          `Partition column '${name}' is a ${type}. Spark reads it well, and PyIceberg rounds doubles ` +
          'there and still shows deleted rows where the value is NaN',
      ),
  ];
}

function icebergSchema({ fields }: SchemaPlan): SchemaInput {
  return { type: 'struct', 'schema-id': 0, fields };
}

function partitionsMatch(table: IcebergTable, { partitionFields }: SchemaPlan): boolean {
  const { fields } = table.spec();
  return (
    fields.length === partitionFields.length &&
    fields.every(
      (field, index) => field.transform === 'identity' && field['source-id'] === partitionFields[index]?.id,
    )
  );
}

/** Changes the schema, partitioning and properties that the new files depend on. */
async function applyLayout(change: TableChange, plan: SyncPlan): Promise<void> {
  const { schema, formatVersion, repartitioned, schemaChanged } = plan;
  if (formatVersion === 3 && change.table.metadata['format-version'] === 2) {
    await change.upgrade(3);
  }
  if (repartitioned && change.table.spec().fields.length > 0) {
    // The partitioning must not hold on to a column that the new schema drops.
    await change.partitionBy([]);
  }
  if (schemaChanged) {
    await change.updateSchema(icebergSchema(schema));
  }
  if (repartitioned && schema.partitionFields.length > 0) {
    await change.partitionBy(schema.partitionFields);
  }
  const mapping = JSON.stringify(schema.mapping);
  if (change.table.properties()[nameMappingProperty] !== mapping) {
    await change.updateProperties({ [nameMappingProperty]: mapping });
  }
}

type Removals = Required<Pick<FileDelta, 'removeDataFiles' | 'removeDeleteFiles'>>;

/**
 * Iceberg cannot remove and add the same data file in one snapshot. Files that come back with other
 * rows or another partition leave in a snapshot of their own, inside of the same commit.
 */
function planRemovals({ files, deletes, added }: SyncPlan): { first: Removals; last: Removals } {
  const locations = new Set(added.map(({ location }) => location));
  const returning = files.removed.some(({ file }) => locations.has(file.path)) ? files.removed : [];
  const leaving = returning.length > 0 ? [] : files.removed;
  const restored = new Set(deletes.restored.map(({ task }) => task));
  const firstTasks = [...returning, ...restored];
  const first = {
    removeDataFiles: firstTasks.map(({ file }) => file.path),
    removeDeleteFiles: deleteReferences(firstTasks),
  };
  const done = new Set(first.removeDeleteFiles.map(referenceKey));
  const outdated = deletes.outdated.filter((task) => !restored.has(task));
  return {
    first,
    last: {
      removeDataFiles: leaving.map(({ file }) => file.path),
      removeDeleteFiles: deleteReferences([...leaving, ...outdated]).filter(
        (reference) => !done.has(referenceKey(reference)),
      ),
    },
  };
}

function deleteReferences(tasks: readonly FileScanTask[]): DeleteFileReference[] {
  const references = tasks.flatMap(({ deletes }) =>
    deletes.map(({ file: { path, format, contentOffset } }) =>
      format === 'PUFFIN' ? { path, contentOffset: defined(contentOffset, `blob offset of ${path}`) } : path,
    ),
  );
  return [...new Map(references.map((reference) => [referenceKey(reference), reference])).values()];
}

function referenceKey(reference: DeleteFileReference): string {
  return typeof reference === 'string' ? reference : `${reference.path}#${String(reference.contentOffset)}`;
}

function result(
  status: SyncStatus,
  delta: DeltaTable,
  table: IcebergTable | undefined,
  plan: Pick<SyncPlan, 'formatVersion'> & Partial<SyncPlan>,
): DeltaToIcebergDetails {
  return {
    status,
    sourceVersion: delta.version,
    snapshotId: table?.currentSnapshot()?.['snapshot-id'],
    formatVersion: plan.formatVersion,
    metadataLocation: table?.metadataLocation,
    filesAdded: plan.files?.added.length ?? 0,
    filesRemoved: plan.files?.removed.length ?? 0,
    deletesUpdated: plan.deletes?.filesChanged ?? 0,
    schemaChanged: plan.schemaChanged ?? false,
    warnings: plan.warnings ?? [],
  };
}
