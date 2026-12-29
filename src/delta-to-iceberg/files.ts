import { isDeepStrictEqual } from 'node:util';
import type { AddFile, DeltaTable } from 'delta-typescript';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type { DataFileDescriptor, FileScanTask, IcebergTable } from 'iceberg-typescript/table';
import { mapConcurrent } from '../concurrency.js';
import { containsRows, readIcebergVectors } from '../deletion-vectors.js';
import type { DeletedRows } from '../deletion-vectors.js';
import { ignoreOtherColumns } from '../name-mapping.js';
import type { NameMapping } from '../name-mapping.js';
import { readFooter, type ParquetNode } from '../parquet/footer.js';
import { XTableError, countOf, getXTableErrorCode } from '../errors.js';
import { isLocalTime, partitionValue } from '../values.js';
import { fileMetrics, metricsKey, sourceMetricsKey, statisticFields } from './metrics.js';
import { checkReadable } from './readable.js';
import type { SchemaPlan } from './schema.js';
import type { DeltaStore } from '../delta-store.js';
import { readDeltaVectors, vectorKey } from './vectors.js';

export interface SourceFile {
  readonly location: string;
  readonly add: AddFile;
  /** Typed values in source partition order, shared by preview, data and deletes. */
  readonly partition: readonly unknown[];
}

export interface FilePlan {
  readonly added: readonly SourceFile[];
  /** Scan tasks of the files that only the Iceberg table has. */
  readonly removed: readonly FileScanTask[];
  readonly kept: readonly KeptFile[];
}

/** A file in both tables, with the scan task of the Iceberg table. */
export interface KeptFile extends SourceFile {
  readonly task: FileScanTask;
}

export interface ReadOptions {
  readonly concurrency: number;
  readonly signal: AbortSignal | undefined;
}

/** Compares the live files of both tables. */
export async function planFiles(
  source: DeltaStore,
  delta: DeltaTable,
  table: IcebergTable | undefined,
  repartitioned: boolean,
  schema: SchemaPlan,
  synced: DeltaTable | undefined,
): Promise<FilePlan> {
  const { partitionFields } = schema;
  const sourceKey = sourceMetricsKey(schema);
  const previous = new Map(synced?.files().map((file) => [file.path, file]));
  function sameMetrics(add: AddFile, task: FileScanTask): boolean {
    // An add action can correct statistics while retaining immutable Parquet bytes.
    const prior = previous.get(add.path);
    if (
      prior &&
      prior.stats === add.stats &&
      (prior.stats_parsed === add.stats_parsed || isDeepStrictEqual(prior.stats_parsed, add.stats_parsed))
    ) {
      return true;
    }
    return sourceKey(add) === (prior ? sourceKey(prior) : metricsKey(task.file.recordCount, task.file));
  }
  const tasks = (await table?.planFiles()) ?? [];
  const live = new Map(tasks.map((task) => [task.file.path, task]));
  const added: SourceFile[] = [];
  const kept: KeptFile[] = [];
  const spec = table?.spec().fields;
  const unpartitioned: readonly unknown[] = [];
  for (const add of delta.files()) {
    const location = source.fileLocation(add.path);
    const task = live.get(location);
    const partition = partitionFields.length
      ? partitionFields.map(({ type, storageName, name }) =>
          partitionValue(type, add.partitionValues[storageName], name),
        )
      : unpartitioned;
    // Delta can replace an add action while keeping its Parquet object. Its
    // partition is part of the logical file and applies to delete files too.
    if (
      task &&
      !repartitioned &&
      task.file.fileSize === BigInt(add.size) &&
      sameMetrics(add, task) &&
      partition.every((value, i) => {
        const field = spec?.[i];
        return field && Object.is(value, task.file.partition[field.name]);
      })
    ) {
      kept.push({ location, add, partition, task });
      live.delete(location);
    } else {
      added.push({ location, add, partition });
    }
  }
  return { added, removed: [...live.values()], kept };
}

export interface PreparedFile extends SourceFile {
  readonly rows: bigint;
  readonly metrics: ReturnType<typeof fileMetrics>;
}

export interface PreparedFiles {
  readonly files: readonly PreparedFile[];
  /** Number of files with timestamps in the INT96 layout. */
  readonly int96: number;
  /** Name mapping that covers every column of the files. */
  readonly mapping: NameMapping;
}

/** Physical IDs can outlive Delta columns even when the table matches files by name. */
export class PhysicalIds {
  readonly reserved: Set<number>;
  collision = false;

  constructor(
    previous: ReadonlySet<number> | undefined,
    readonly lastId: number,
    readonly mayReplan: boolean,
  ) {
    this.reserved = new Set(previous);
  }

  readonly deferMissing = (id: number): boolean => {
    if (!this.mayReplan || id <= this.lastId) {
      return false;
    }
    this.reserved.add(id);
    this.collision = true;
    return true;
  };

  inspect(columns: readonly ParquetNode[], schema: SchemaPlan): void {
    for (const { id, children } of columns) {
      if (id !== undefined && id > this.lastId && !schema.storageNames.has(id)) {
        this.reserved.add(id);
      }
      if (children.length) {
        this.inspect(children, schema);
      }
    }
  }
}

export async function prepareChanges(
  source: DeltaStore,
  settings: ReadOptions,
  target: string | undefined,
  files: FilePlan,
  schema: SchemaPlan,
  physical: PhysicalIds,
  audit: boolean,
): Promise<PreparedFiles> {
  try {
    const prepared = await prepareFiles(source, files.added, schema, settings, physical);
    if (audit || schema.replaced) {
      const added = new Set(files.added.map((file) => file.location));
      const kept = files.kept.filter((file) => !added.has(file.location));
      await prepareFiles(source, kept, schema, settings, physical);
    }
    return prepared;
  } catch (error) {
    if (target && schema.renumbered && getXTableErrorCode(error) === 'UNREADABLE_FILE') {
      throw new XTableError(
        'TARGET_MISMATCH',
        `${target} has other field IDs than Delta. Sync with the rebuild option to build it again`,
        { cause: error },
      );
    }
    throw error;
  }
}

export function fileWarnings({ files, int96 }: PreparedFiles, { partitionFields }: SchemaPlan): string[] {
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

/** Reads the footer of each file, checks that both formats read it alike and collects metrics. */
export async function prepareFiles(
  source: DeltaStore,
  files: readonly SourceFile[],
  schema: SchemaPlan,
  { concurrency, signal }: ReadOptions,
  physical: PhysicalIds,
): Promise<PreparedFiles> {
  const fields = statisticFields(schema);
  let int96 = 0;
  let { mapping } = schema;
  const prepared = await mapConcurrent(files, concurrency, async (file) => {
    signal?.throwIfAborted();
    const { path, size } = file.add;
    const footer = await readFooter(source.fileReader(path, signal), Number(size), file.location);
    if (footer.hasIds) {
      physical.inspect(footer.columns, schema);
    }
    const readable = checkReadable(
      footer,
      file.location,
      schema,
      undefined,
      undefined,
      physical.deferMissing,
    );
    int96 += readable.int96 ? 1 : 0;
    mapping = ignoreOtherColumns(mapping, footer.columns);
    const metrics = fileMetrics(file.add, footer.rows, fields, schema.storageNames, readable.floatIds);
    return { ...file, rows: footer.rows, metrics };
  });
  return { files: prepared, int96, mapping };
}

/** Partition fields of the target spec, by the ID of their source column. */
export type SpecFields = ReadonlyMap<number, string>;

export function filePartition(
  { partitionFields }: SchemaPlan,
  specFields: SpecFields,
  { partition }: SourceFile,
): Record<string, unknown> {
  return Object.fromEntries(
    partitionFields.map(({ id, name }, i) => [specFields.get(id) ?? name, partition[i]]),
  );
}

export function describeFile(
  file: PreparedFile,
  partition: Record<string, unknown>,
  specId: number,
): DataFileDescriptor {
  return {
    path: file.location,
    format: 'PARQUET',
    fileSize: BigInt(file.add.size),
    recordCount: file.rows,
    partition,
    specId,
    ...file.metrics,
  };
}

export interface DeletePlan {
  readonly replaced: readonly (SourceFile & { readonly rows: DeletedRows })[];
  /** Scan tasks of kept files whose delete files no longer apply. */
  readonly outdated: readonly FileScanTask[];
  /** Kept files to add again, because a new deletion vector cannot bring back a deleted row. */
  readonly restored: readonly KeptFile[];
  readonly filesChanged: number;
}

export interface DeleteOptions extends ReadOptions {
  readonly io: WritableFileIO;
  readonly formatVersion: 2 | 3;
}

/** Finds the files whose deleted rows differ from the last sync and reads those rows. */
export async function planDeletes(
  source: DeltaStore,
  { added, kept }: FilePlan,
  synced: DeltaTable | undefined,
  options: DeleteOptions,
): Promise<DeletePlan> {
  const { concurrency, signal } = options;
  const changed = kept.filter(({ add, task }) => Boolean(add.deletionVector) !== task.deletes.length > 0);
  const candidates = kept.filter(({ add, task }) => add.deletionVector && task.deletes.length > 0);
  if (candidates.length > 0) {
    const before = new Map(synced?.files().map((file) => [file.path, vectorKey(file.deletionVector)]));
    for (const candidate of candidates) {
      const { add } = candidate;
      if (before.get(add.path) !== vectorKey(add.deletionVector)) {
        changed.push(candidate);
      }
    }
  }
  const files = [...added, ...changed];
  const rows = await readDeltaVectors(
    source,
    files.map(({ add }) => add),
    concurrency,
    signal,
  );
  const replaced = files.flatMap((file) => {
    const deleted = rows.get(file.add);
    return deleted ? [{ ...file, rows: deleted }] : [];
  });
  // An Iceberg v3 replacement vector must include every earlier deletion.
  // Group the previous vectors by object just like a forward sync.
  const vectors =
    options.formatVersion < 3
      ? []
      : changed.flatMap(({ add, task }) =>
          rows.has(add) && task.deletes.length === 1 && task.deletes[0]?.file.format === 'PUFFIN'
            ? [task]
            : [],
        );
  const previous = await readIcebergVectors(vectors, options.io, concurrency, signal);
  const restored = changed.filter(({ add, location, task }) => {
    const deleted = rows.get(add);
    if (!deleted || !task.deletes.length || options.formatVersion < 3) {
      return false;
    }
    const prior = previous.get(location);
    return !prior || !containsRows(deleted, prior);
  });
  return {
    replaced,
    outdated: changed.map(({ task }) => task),
    restored,
    filesChanged: changed.length,
  };
}
