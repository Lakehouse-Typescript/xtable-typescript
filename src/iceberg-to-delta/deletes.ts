import { createHash, randomUUID } from 'node:crypto';
import type { AddFile } from 'delta-typescript';
import { decodeDeletionVector, encodeDeletionVector } from 'iceberg-typescript/puffin';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type { FileScanTask, IcebergTable } from 'iceberg-typescript/table';
import { unframeBitmap, vectorPath, vectorReference } from '../binary.js';
import { mapConcurrent } from '../concurrency.js';
import type { DeltaStore } from '../delta-store.js';
import { XTableError, defined } from '../errors.js';

export type DeletionVector = NonNullable<AddFile['deletionVector']>;

/** Tag of a Delta file that names the Iceberg delete files behind its deletion vector. */
export const deletesTag = 'xtable.iceberg.deletes';

/**
 * Folder for deletion vectors. Delta's VACUUM and Iceberg's orphan file removal leave folders alone
 * when their name starts with an underscore.
 */
export const vectorFolder = '_xtable';

type DeleteFile = FileScanTask['deletes'][number]['file'];

export function deletesKey({ deletes }: Pick<FileScanTask, 'deletes'>): string | undefined {
  if (deletes.length === 0) {
    return;
  }
  const names = deletes.map(({ file }) => `${file.path}#${file.contentOffset ?? ''}`).sort();
  return createHash('sha256').update(names.join('\n')).digest('base64url').slice(0, 27);
}

/** Deleted row positions of one data file in the frame that both formats store. */
export interface DeletedRows {
  readonly frame: Uint8Array;
  readonly count: bigint;
}

export interface DeleteReadOptions {
  readonly io: WritableFileIO;
  readonly concurrency: number;
  readonly signal: AbortSignal | undefined;
}

/** Reads the deleted rows of each task, by data file location. */
export async function readDeletedRows(
  table: IcebergTable,
  tasks: readonly FileScanTask[],
  options: DeleteReadOptions,
): Promise<ReadonlyMap<string, DeletedRows>> {
  const isVector = ({ deletes: [first, ...others] }: FileScanTask): boolean =>
    first?.file.format === 'PUFFIN' && others.length === 0;
  const vectors = await mapConcurrent(tasks.filter(isVector), options.concurrency, async ({ file, deletes }) => {
    const vector = defined(deletes[0], 'deletion vector').file;
    return [file.path, await readVector(vector, options)] as const;
  });
  const scanned = await scanDeletedRows(
    table,
    tasks.filter((task) => !isVector(task)),
    options.signal,
  );
  return new Map([...vectors, ...scanned]);
}

async function readVector(vector: DeleteFile, { io, signal }: DeleteReadOptions): Promise<DeletedRows> {
  const offset = Number(defined(vector.contentOffset, `blob offset in ${vector.path}`));
  const length = Number(defined(vector.contentSize, `blob size in ${vector.path}`));
  const frame = io.readRange
    ? await io.readRange(vector.path, BigInt(offset), length, vector.fileSize, signal)
    : (await io.read(vector.path, signal)).subarray(offset, offset + length);
  unframeBitmap(frame, vector.path);
  const { cardinality } = decodeDeletionVector(frame);
  if (cardinality !== vector.recordCount) {
    throw new XTableError(
      'CORRUPT_DATA',
      `Expected ${vector.recordCount} deleted rows in ${vector.path}, found ${cardinality}`,
    );
  }
  return { frame, count: cardinality };
}

/** Finds rows that position and equality deletes remove: the ones that a scan leaves out. */
async function scanDeletedRows(
  table: IcebergTable,
  tasks: readonly FileScanTask[],
  signal: AbortSignal | undefined,
): Promise<[string, DeletedRows][]> {
  if (tasks.length === 0) {
    return [];
  }
  const kept = new Map(tasks.map(({ file }) => [file.path, new Uint8Array(Number(file.recordCount))]));
  for await (const { rowCount, columns } of table.scanColumns(
    { columns: ['_file', '_pos'], ...(signal && { signal }) },
    tasks,
  )) {
    const files = columns['_file'] ?? [];
    const positions = columns['_pos'] ?? [];
    for (let row = 0; row < rowCount; row++) {
      const rows = defined(kept.get(String(files[row])), 'scanned data file');
      rows[Number(positions[row])] = 1;
    }
  }
  return Array.from(kept, ([path, rows]) => {
    const { bytes, cardinality } = encodeDeletionVector(deletedPositions(rows));
    return [path, { frame: bytes, count: cardinality }];
  });
}

function* deletedPositions(kept: Uint8Array): Generator<bigint, void, unknown> {
  for (const [position, isKept] of kept.entries()) {
    if (isKept === 0) {
      yield BigInt(position);
    }
  }
}

export interface WrittenVectors {
  /** Storage key of the file, or undefined when no rows are deleted. */
  readonly key: string | undefined;
  readonly vectors: ReadonlyMap<string, DeletionVector>;
}

const formatVersion = 1;

/** Writes the deleted rows of all files to one Delta deletion vector file. */
export async function writeVectors(
  target: DeltaStore,
  deleted: ReadonlyMap<string, DeletedRows>,
): Promise<WrittenVectors> {
  const filled = [...deleted].filter(([, { count }]) => count > 0n);
  if (filled.length === 0) {
    return { key: undefined, vectors: new Map() };
  }
  const reference = vectorReference(vectorFolder, randomUUID());
  const vectors = new Map<string, DeletionVector>();
  let offset = 1;
  for (const [path, { frame, count }] of filled) {
    vectors.set(path, {
      storageType: 'u',
      pathOrInlineDv: reference,
      offset,
      sizeInBytes: frame.length - 8,
      cardinality: count,
    });
    offset += frame.length;
  }
  const key = vectorPath(reference);
  await target.create(key, Buffer.concat([Uint8Array.of(formatVersion), ...filled.map(([, { frame }]) => frame)]));
  return { key, vectors };
}
