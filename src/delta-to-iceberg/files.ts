import type { AddFile, DeltaTable } from 'delta-typescript';
import type { Field } from 'iceberg-typescript/metadata';
import type { DataFileDescriptor, FileScanTask, IcebergTable } from 'iceberg-typescript/table';
import { mapConcurrent } from '../concurrency.js';
import { readFooter } from '../parquet/footer.js';
import { checkReadable } from '../parquet/readable.js';
import { partitionValue } from '../values.js';
import { fileMetrics } from './metrics.js';
import type { SchemaPlan } from './schema.js';
import type { DeltaSource } from './source.js';
import { readDeletedRows, vectorKey } from './vectors.js';
import type { DeletedRows } from './vectors.js';

export interface SourceFile {
  readonly location: string;
  readonly add: AddFile;
}

export interface FilePlan {
  readonly added: readonly SourceFile[];
  readonly removed: readonly string[];
  /** Files in both tables, with the scan task of the Iceberg table. */
  readonly kept: readonly (SourceFile & { readonly task: FileScanTask })[];
}

export interface ReadOptions {
  readonly concurrency: number;
  readonly signal: AbortSignal | undefined;
}

/** Compares the live files of both tables. */
export async function planFiles(
  source: DeltaSource,
  delta: DeltaTable,
  table: IcebergTable | undefined,
  repartitioned: boolean,
): Promise<FilePlan> {
  const tasks = (await table?.planFiles()) ?? [];
  const live = new Map(tasks.map((task) => [task.file.path, task]));
  const added: SourceFile[] = [];
  const kept: (SourceFile & { task: FileScanTask })[] = [];
  for (const add of delta.files()) {
    const location = source.fileLocation(add.path);
    const task = live.get(location);
    if (task && !repartitioned && task.file.fileSize === BigInt(add.size)) {
      kept.push({ location, add, task });
      live.delete(location);
    } else {
      added.push({ location, add });
    }
  }
  return { added, removed: [...live.keys()], kept };
}

export interface PreparedFile extends SourceFile {
  readonly rows: bigint;
  readonly metrics: ReturnType<typeof fileMetrics>;
}

/** Reads the footer of each file, checks that both formats read it alike and collects metrics. */
export async function prepareFiles(
  source: DeltaSource,
  files: readonly SourceFile[],
  schema: SchemaPlan,
  { concurrency, signal }: ReadOptions,
): Promise<{ readonly files: readonly PreparedFile[]; readonly int96: number }> {
  const partitionIds = new Set(schema.partitionFields.map(({ id }) => id));
  const statisticFields = schema.fields.filter(({ id }: Field) => !partitionIds.has(id));
  let int96 = 0;
  const prepared = await mapConcurrent(files, concurrency, async (file) => {
    signal?.throwIfAborted();
    const { path, size } = file.add;
    const footer = await readFooter(source.fileReader(path, signal), Number(size), file.location);
    const readable = checkReadable(footer, schema.fields, {
      path: file.location,
      names: schema.storageNames,
      match: schema.match,
    });
    int96 += readable.int96 ? 1 : 0;
    const metrics = fileMetrics(file.add, footer.rows, statisticFields, schema.storageNames, readable.floatIds);
    return { ...file, rows: footer.rows, metrics };
  });
  return { files: prepared, int96 };
}

/** Partition fields of the target spec, by the ID of their source column. */
export type SpecFields = ReadonlyMap<number, string>;

export function filePartition(
  { partitionFields }: SchemaPlan,
  specFields: SpecFields,
  { partitionValues }: AddFile,
): Record<string, unknown> {
  return Object.fromEntries(
    partitionFields.map(({ id, name, type, storageName }) => [
      specFields.get(id) ?? name,
      partitionValue(type, partitionValues[storageName], name),
    ]),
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
  /** Delete files of the Iceberg table that no longer apply. */
  readonly removed: readonly FileScanTask['deletes'][number]['file'][];
  readonly filesChanged: number;
}

/** Finds the files whose deleted rows differ from the last sync and reads those rows. */
export async function planDeletes(
  source: DeltaSource,
  { added, kept }: FilePlan,
  synced: () => Promise<DeltaTable | undefined>,
  { concurrency, signal }: ReadOptions,
): Promise<DeletePlan> {
  const changed = kept.filter(({ add, task }) => Boolean(add.deletionVector) !== task.deletes.length > 0);
  const candidates = kept.filter(({ add, task }) => add.deletionVector && task.deletes.length > 0);
  if (candidates.length > 0) {
    const before = new Map((await synced())?.files().map((file) => [file.path, vectorKey(file.deletionVector)]));
    changed.push(
      ...candidates.filter(({ add }) => before.get(add.path) !== vectorKey(add.deletionVector)),
    );
  }
  const removed = new Map(
    changed.flatMap(({ task }) =>
      task.deletes.map(({ file }) => [`${file.path}#${file.contentOffset ?? ''}`, file] as const),
    ),
  );
  const replaced = await mapConcurrent(
    [...added, ...changed].flatMap(({ location, add }) =>
      add.deletionVector ? [{ location, add, vector: add.deletionVector }] : [],
    ),
    concurrency,
    async ({ location, add, vector }) => ({
      location,
      add,
      rows: await readDeletedRows(source, add, vector, signal),
    }),
  );
  return { replaced, removed: [...removed.values()], filesChanged: changed.length };
}
