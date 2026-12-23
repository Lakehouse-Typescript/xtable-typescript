import type { AddFile, DeltaTable } from 'delta-typescript';
import type { FileScanTask, IcebergTable } from 'iceberg-typescript/table';
import { mapConcurrent } from '../concurrency.js';
import type { DeltaStore } from '../delta-store.js';
import { XTableError } from '../errors.js';
import type { IcebergField } from '../iceberg-schema.js';
import { readNameMapping } from '../name-mapping.js';
import { readFooter } from '../parquet/footer.js';
import { locateColumns } from './columns.js';
import type { FileColumns } from './columns.js';
import { deletesKey, deletesTag } from './deletes.js';
import { choosePartitionColumns, partitionReader, samePartitions } from './partitions.js';
import type { PartitionReader } from './partitions.js';
import { chooseLayout, currentLayout, fitsLayout } from './layout.js';
import type { ColumnLayout } from './layout.js';

export interface LiveFile {
  /** Path in the Delta log. */
  readonly path: string;
  readonly task: FileScanTask;
  /** Identifies the delete files that apply to the file. */
  readonly deletes: string | undefined;
  /** Entry of the file in the Delta table. */
  readonly active: AddFile | undefined;
}

export interface ReadOptions {
  readonly concurrency: number;
  readonly signal: AbortSignal | undefined;
}

/** Lists the live data files of the Iceberg table with their entries in the Delta table. */
export async function listLiveFiles(
  table: IcebergTable,
  target: DeltaStore,
  delta: DeltaTable | undefined,
  { concurrency, signal }: ReadOptions,
): Promise<readonly LiveFile[]> {
  const tasks = await table.planFiles();
  signal?.throwIfAborted();
  const active = new Map(delta?.files().map((file) => [file.path, file]));
  const files = await mapConcurrent(tasks, concurrency, async (task) => {
    assertReadable(task);
    const path = await target.logPath(task.file.path, task.file.fileSize);
    const entry = active.get(path);
    return {
      path,
      task,
      deletes: deletesKey(task),
      active: entry && BigInt(entry.size) === task.file.fileSize ? entry : undefined,
    };
  });
  const seen = new Set<string>();
  for (const { path } of files) {
    if (seen.has(path)) {
      throw new XTableError('UNSUPPORTED_FEATURE', `The Iceberg table holds ${path} more than once`);
    }
    seen.add(path);
  }
  return files;
}

function assertReadable({ file }: FileScanTask): void {
  if (file.format !== 'PARQUET') {
    throw new XTableError('UNSUPPORTED_FEATURE', `Delta needs Parquet, and ${file.path} is ${file.format}`);
  }
  if (file.keyMetadata?.length) {
    throw new XTableError('UNSUPPORTED_FEATURE', `Encrypted data file: ${file.path}`);
  }
}

export interface FileLayout extends ColumnLayout {
  readonly partitionColumns: readonly IcebergField[];
  readonly partitionValues: PartitionReader;
  /** Columns that Delta keeps file statistics for. */
  readonly statisticFields: readonly IcebergField[];
}

/** Decides how Delta finds the columns and checks every file that was not checked before. */
export async function planLayout(
  table: IcebergTable,
  target: DeltaStore,
  files: readonly LiveFile[],
  /** The Delta table, when an earlier sync checked its files against the same schema. */
  checked: DeltaTable | undefined,
  { concurrency, signal }: ReadOptions,
): Promise<FileLayout> {
  const { fields } = table.schema;
  const partitionValues = partitionReader(table);
  const partitionColumns = choosePartitionColumns(
    table,
    files.map(({ task }) => task),
    partitionValues,
  );
  const partitionIds = new Set(partitionColumns.map(({ id }) => id));
  const partitioning = {
    partitionColumns,
    partitionValues,
    statisticFields: fields.filter(({ id }) => !partitionIds.has(id)),
  };
  const mapping = readNameMapping(table.properties());
  const locate = (selected: readonly LiveFile[]): Promise<FileColumns[]> =>
    mapConcurrent(selected, concurrency, async ({ path, task }) => {
      signal?.throwIfAborted();
      const footer = await readFooter(target.fileReader(path, signal), Number(task.file.fileSize), path);
      if (footer.rows !== task.file.recordCount) {
        throw new XTableError(
          'CORRUPT_DATA',
          `Expected ${task.file.recordCount} rows in ${path}, found ${footer.rows}`,
        );
      }
      return locateColumns({ path, footer, mapping, partition: partitionValues(task), partitionIds }, fields);
    });
  if (checked && samePartitions(checked, partitionColumns)) {
    const layout = currentLayout(checked, fields);
    const added = await locate(files.filter(({ active }) => !active));
    if (layout && added.every((file) => fitsLayout(fields, layout, file))) {
      return { ...layout, ...partitioning };
    }
  }
  return { ...chooseLayout(fields, await locate(files)), ...partitioning };
}

/** Tells whether the deleted rows in the Delta table are the ones that apply now. */
export function hasCurrentDeletes({ active, deletes }: LiveFile): boolean {
  return active !== undefined && active.tags?.[deletesTag] === deletes;
}
