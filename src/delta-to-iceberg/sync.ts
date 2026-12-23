import { join } from 'node:path';
import type { DeltaTable } from 'delta-typescript';
import type { SchemaInput } from 'iceberg-typescript/metadata';
import type { DeleteFileReference, IcebergTable } from 'iceberg-typescript/table';
import { XTableError, defined, getXTableErrorCode } from '../errors.js';
import { icebergStore } from '../iceberg-store.js';
import type { IcebergStore, TableChange } from '../iceberg-store.js';
import { pathWithin } from '../locations.js';
import { nameMappingProperty, readNameMapping } from '../name-mapping.js';
import type { DeltaLocation, FileChanges, IcebergLocation, SyncOptions, SyncStatus } from '../types.js';
import { writeDeletes } from './deletes.js';
import { describeFile, filePartition, planDeletes, planFiles, prepareFiles } from './files.js';
import type { DeletePlan, FilePlan, PreparedFile, SpecFields } from './files.js';
import { parseInterval, trimHistory } from './history.js';
import { planSchema, sameFields } from './schema.js';
import type { SchemaPlan } from './schema.js';
import { deltaSource } from './source.js';
import type { DeltaSource } from './source.js';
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

export interface DeltaToIcebergResult extends FileChanges {
  readonly status: SyncStatus;
  /** Delta version that the Iceberg table now shows. */
  readonly sourceVersion: bigint;
  /** Undefined for a table without data and for a dry run that would create it. */
  readonly snapshotId: bigint | undefined;
  readonly formatVersion: 2 | 3;
  /** Undefined for a dry run that would create the table. */
  readonly metadataLocation: string | undefined;
}

interface Settings extends Omit<DeltaToIcebergOptions, 'signal'> {
  readonly concurrency: number;
  readonly signal: AbortSignal | undefined;
}

const commitAttempts = 5;
const defaultConcurrency = 16;
const week = 604_800_000;

/** Makes a Delta table readable as an Iceberg table by writing Iceberg metadata for its files. */
export async function syncDeltaToIceberg(
  delta: DeltaLocation,
  options: DeltaToIcebergOptions = {},
): Promise<DeltaToIcebergResult> {
  const settings = checkOptions(options);
  const source = deltaSource(delta);
  const store = icebergStore(options.target ?? defaultTarget(source));
  assertSeparate(source, store);
  if (options.rebuild) {
    await discardTarget(store, settings);
  }
  for (let attempt = 1; ; attempt++) {
    settings.signal?.throwIfAborted();
    try {
      return await new DeltaToIcebergSync(source, store, settings).run();
    } catch (error) {
      if (getXTableErrorCode(error) !== 'COMMIT_CONFLICT' || attempt === commitAttempts) {
        throw error;
      }
    }
  }
}

function checkOptions(options: DeltaToIcebergOptions): Settings {
  const { concurrency = defaultConcurrency, formatVersion, historyRetentionMs = 0, signal } = options;
  if (!Number.isSafeInteger(concurrency) || concurrency < 1) {
    throw new XTableError('INVALID_ARGUMENT', 'concurrency must be a positive integer');
  }
  if (formatVersion !== undefined && formatVersion !== 2 && formatVersion !== 3) {
    throw new XTableError('INVALID_ARGUMENT', 'formatVersion must be 2 or 3');
  }
  if (!Number.isFinite(historyRetentionMs) || historyRetentionMs < 0) {
    throw new XTableError('INVALID_ARGUMENT', 'historyRetentionMs must be zero or more milliseconds');
  }
  return { ...options, concurrency, signal };
}

function defaultTarget({ directory }: DeltaSource): string {
  if (directory === undefined) {
    throw new XTableError('INVALID_ARGUMENT', 'A Delta table in object storage needs a catalog target');
  }
  // Delta's VACUUM leaves folders alone when their name starts with an underscore.
  return join(directory, '_iceberg');
}

/** Refuses a target directory where one table would delete files of the other. */
function assertSeparate(source: DeltaSource, store: IcebergStore): void {
  if (source.directory === undefined || !('directory' in store) || typeof store.directory !== 'string') {
    return;
  }
  const inside = pathWithin(source.directory, store.directory);
  const around = pathWithin(store.directory, source.directory);
  if (around !== undefined || (inside !== undefined && !/^_(?!delta_log)/.test(inside))) {
    throw new XTableError(
      'INVALID_ARGUMENT',
      `Keep the Iceberg table outside of ${source.directory} or in a folder there that starts with '_'`,
    );
  }
}

async function discardTarget(store: IcebergStore, { dryRun, signal }: Settings): Promise<void> {
  const table = await store.load(signal);
  if (table) {
    // Only a table that a sync made can be made again.
    readTargetState(table, store);
    if (!dryRun) {
      await store.drop(signal);
    }
  }
}

interface SyncPlan {
  readonly schema: SchemaPlan;
  readonly formatVersion: 2 | 3;
  readonly repartitioned: boolean;
  readonly schemaChanged: boolean;
  readonly files: FilePlan;
  readonly added: readonly PreparedFile[];
  readonly deletes: DeletePlan;
  readonly warnings: readonly string[];
}

class DeltaToIcebergSync {
  constructor(
    readonly source: DeltaSource,
    readonly store: IcebergStore,
    readonly settings: Settings,
  ) {}

  async run(): Promise<DeltaToIcebergResult> {
    const { dryRun, rebuild, signal } = this.settings;
    // The target loads first, so the Delta version can only be the same or newer.
    const loaded = await this.store.load(signal);
    const table = dryRun && rebuild ? undefined : loaded;
    const delta = await this.source.open();
    const state = table && (await this.#checkTarget(table, delta));
    const formatVersion = this.#formatVersion(delta, table);
    if (
      table?.metadata['format-version'] === formatVersion &&
      state?.sourceVersion === delta.version &&
      !state.rewritten
    ) {
      const trimmed = dryRun ? table : await this.#trim(table, delta);
      return result('up-to-date', delta, trimmed, { formatVersion });
    }
    const plan = await this.#plan(delta, table, state, formatVersion);
    const status = state?.sourceVersion === undefined ? 'created' : 'updated';
    if (dryRun) {
      return result(status, delta, table, plan);
    }
    const base = table ?? (await this.#create(delta, plan));
    const committed = await this.#commit(delta, base, plan);
    return result(status, delta, await this.#trim(committed, delta), plan);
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
    const files = await planFiles(this.source, delta, table, repartitioned);
    const prepared = await prepareFiles(this.source, files.added, schema, this.settings);
    if (schema.replaced) {
      await prepareFiles(this.source, files.kept, schema, this.settings);
    }
    const synced = () =>
      state?.rewritten ? Promise.resolve(undefined) : versionIfPresent(delta, state?.sourceVersion);
    return {
      schema,
      formatVersion,
      repartitioned,
      schemaChanged: table !== undefined && !sameFields(table.schema.fields, schema.fields),
      files,
      added: prepared.files,
      deletes: await planDeletes(this.source, files, synced, this.settings),
      warnings:
        prepared.int96 > 0
          ? [`${prepared.int96} files store INT96 timestamps, which some Iceberg readers do not support`]
          : [],
    };
  }

  #formatVersion(delta: DeltaTable, table: IcebergTable | undefined): 2 | 3 {
    const requested = this.settings.formatVersion;
    if (!table) {
      const features = delta.protocol.readerFeatures ?? [];
      return requested ?? (features.some((name) => /^(?:deletionVectors|variantType)/.test(name)) ? 3 : 2);
    }
    const current = table.metadata['format-version'] >= 3 ? 3 : 2;
    if (requested !== undefined && requested < current) {
      throw new XTableError(
        'INVALID_ARGUMENT',
        `${this.store.name} has format version ${current}. Sync with the rebuild option to lower it`,
      );
    }
    return requested ?? current;
  }

  #create(delta: DeltaTable, { schema, formatVersion }: SyncPlan): Promise<IcebergTable> {
    return this.store.create(
      {
        schema: icebergSchema(schema),
        partitionSpec: {
          'spec-id': 0,
          fields: schema.partitionFields.map(({ id, name }, index) => ({
            'field-id': 1000 + index,
            'source-id': id,
            name,
            transform: 'identity',
          })),
        },
        formatVersion,
        properties: { ...creationProperties(delta), [nameMappingProperty]: JSON.stringify(schema.mapping) },
      },
      this.settings.signal,
    );
  }

  async #commit(delta: DeltaTable, base: IcebergTable, plan: SyncPlan): Promise<IcebergTable> {
    const written: string[] = [];
    try {
      return await this.store.change(
        base,
        async (change) => {
          await applyLayout(change, plan);
          await this.#applyFiles(change, delta, plan, written);
          await change.updateProperties(syncProperties(delta, change.table));
        },
        this.settings.signal,
      );
    } catch (error) {
      if (getXTableErrorCode(error) === 'COMMIT_CONFLICT') {
        await Promise.allSettled(written.map((path) => this.store.io.delete(path)));
      }
      throw error;
    }
  }

  async #applyFiles(
    change: TableChange,
    delta: DeltaTable,
    { schema, formatVersion, files, added, deletes }: SyncPlan,
    written: string[],
  ): Promise<void> {
    const { table } = change;
    const spec = table.spec();
    const specId = spec['spec-id'];
    const specFields: SpecFields = new Map(
      spec.fields.flatMap(({ 'source-id': id, name }) => (id === undefined ? [] : [[id, name] as const])),
    );
    const addDeleteFiles = await writeDeletes(
      deletes.replaced.map(({ location, add, rows }) => ({
        path: location,
        partition: filePartition(schema, specFields, add),
        specId,
        rows,
      })),
      { io: this.store.io, location: table.location(), formatVersion, ...this.settings },
    );
    written.push(...new Set(addDeleteFiles.map(({ path }) => path)));
    const changes = {
      addDataFiles: added.map((file) => describeFile(file, filePartition(schema, specFields, file.add), specId)),
      removeDataFiles: files.removed,
      addDeleteFiles,
      removeDeleteFiles: deletes.removed.map(deleteReference),
    };
    if (Object.values(changes).some((list) => list.length > 0)) {
      await change.rowDelta(changes, {
        expectedSnapshotId: table.currentSnapshot()?.['snapshot-id'] ?? null,
        retries: 0,
        trustFileMetadata: true,
        allowMissingWriteDefaults: true,
        snapshotSummary: snapshotSummary(delta),
      });
    }
  }

  #trim(table: IcebergTable, delta: DeltaTable): Promise<IcebergTable> {
    const kept = parseInterval(delta.metadata.configuration['delta.deletedFileRetentionDuration']);
    const retentionMs = this.settings.historyRetentionMs ?? kept ?? week;
    return trimHistory(table, this.store, { ...this.settings, retentionMs });
  }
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

function deleteReference({ path, format, contentOffset }: DeletePlan['removed'][number]): DeleteFileReference {
  return format === 'PUFFIN'
    ? { path, contentOffset: defined(contentOffset, `blob offset of ${path}`) }
    : path;
}

function result(
  status: SyncStatus,
  delta: DeltaTable,
  table: IcebergTable | undefined,
  plan: Pick<SyncPlan, 'formatVersion'> & Partial<SyncPlan>,
): DeltaToIcebergResult {
  return {
    status,
    sourceVersion: delta.version,
    snapshotId: table?.currentSnapshot()?.['snapshot-id'],
    formatVersion: plan.formatVersion,
    metadataLocation: table?.metadataLocation,
    filesAdded: plan.added?.length ?? 0,
    filesRemoved: plan.files?.removed.length ?? 0,
    deletesUpdated: plan.deletes?.filesChanged ?? 0,
    schemaChanged: plan.schemaChanged ?? false,
    warnings: plan.warnings ?? [],
  };
}
