import type { AddFile, DeltaTable } from 'delta-typescript';
import type { Field } from 'iceberg-typescript/metadata';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type { DataFileDescriptor, FileScanTask, IcebergTable } from 'iceberg-typescript/table';
import { mapConcurrent } from '../concurrency.js';
import { containsRows, readIcebergVector } from '../deletion-vectors.js';
import type { DeletedRows } from '../deletion-vectors.js';
import { ignoreOtherColumns } from '../name-mapping.js';
import type { NameMapping } from '../name-mapping.js';
import { readFooter } from '../parquet/footer.js';
import { partitionValue } from '../values.js';
import { fileMetrics } from './metrics.js';
import { checkReadable } from './readable.js';
import type { SchemaPlan } from './schema.js';
import type { DeltaStore } from '../delta-store.js';
import { readDeletedRows, vectorKey } from './vectors.js';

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
  { partitionFields }: SchemaPlan,
): Promise<FilePlan> {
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

/** Reads the footer of each file, checks that both formats read it alike and collects metrics. */
export async function prepareFiles(
  source: DeltaStore,
  files: readonly SourceFile[],
  schema: SchemaPlan,
  { concurrency, signal }: ReadOptions,
): Promise<PreparedFiles> {
  const partitionIds = new Set(schema.partitionFields.map(({ id }) => id));
  const statisticFields = schema.fields.filter(({ id }: Field) => !partitionIds.has(id));
  let int96 = 0;
  let { mapping } = schema;
  const prepared = await mapConcurrent(files, concurrency, async (file) => {
    signal?.throwIfAborted();
    const { path, size } = file.add;
    const footer = await readFooter(source.fileReader(path, signal), Number(size), file.location);
    const readable = checkReadable(footer, file.location, schema);
    int96 += readable.int96 ? 1 : 0;
    mapping = ignoreOtherColumns(mapping, footer.columns);
    const metrics = fileMetrics(
      file.add,
      footer.rows,
      statisticFields,
      schema.storageNames,
      readable.floatIds,
    );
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
  synced: () => Promise<DeltaTable | undefined>,
  options: DeleteOptions,
): Promise<DeletePlan> {
  const { concurrency, signal } = options;
  const changed = kept.filter(({ add, task }) => Boolean(add.deletionVector) !== task.deletes.length > 0);
  const candidates = kept.filter(({ add, task }) => add.deletionVector && task.deletes.length > 0);
  if (candidates.length > 0) {
    const before = new Map(
      (await synced())?.files().map((file) => [file.path, vectorKey(file.deletionVector)]),
    );
    for (const candidate of candidates) {
      const { add } = candidate;
      if (before.get(add.path) !== vectorKey(add.deletionVector)) {
        changed.push(candidate);
      }
    }
  }
  const read = async (files: readonly SourceFile[]) => {
    const rows = await mapConcurrent(files, concurrency, async ({ add }) =>
      add.deletionVector ? readDeletedRows(source, add, add.deletionVector, signal) : undefined,
    );
    return files.flatMap((file, index) => {
      const deleted = rows[index];
      return deleted ? [{ ...file, rows: deleted }] : [];
    });
  };
  const [ofAdded, ofChanged] = [await read(added), await read(changed)];
  const rows = new Map(ofChanged.map((file) => [file.location, file.rows]));
  const isRestored = await mapConcurrent(changed, concurrency, ({ location, task }) => {
    const deleted = rows.get(location);
    return deleted ? restoresRows(deleted, task.deletes, options) : Promise.resolve(false);
  });
  return {
    replaced: [...ofAdded, ...ofChanged],
    outdated: changed.map(({ task }) => task),
    restored: changed.filter((_, index) => isRestored[index]),
    filesChanged: changed.length,
  };
}

/** Tells whether a new deletion vector leaves out rows that earlier delete files hold. */
async function restoresRows(
  rows: DeletedRows,
  deletes: FileScanTask['deletes'],
  { io, formatVersion, signal }: DeleteOptions,
): Promise<boolean> {
  if (formatVersion < 3) {
    return false;
  }
  for (const { file } of deletes) {
    if (file.format !== 'PUFFIN' || !containsRows(rows, await readIcebergVector(file, io, signal))) {
      return true;
    }
  }
  return false;
}
