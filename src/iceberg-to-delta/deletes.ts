import { createHash, randomUUID } from 'node:crypto';
import type { AddFile } from 'delta-typescript';
import { encodeDeletionVector } from 'iceberg-typescript/puffin';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type { FileScanTask, IcebergTable } from 'iceberg-typescript/table';
import { vectorPath, vectorReference } from '../binary.js';
import { readIcebergVectors } from '../deletion-vectors.js';
import type { DeletedRows } from '../deletion-vectors.js';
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

export function deletesKey({ deletes }: Pick<FileScanTask, 'deletes'>): string | undefined {
  if (deletes.length === 0) {
    return;
  }
  // Bind the cache entry to the interpretation of each immutable delete file.
  // JSON tuples preserve boundaries even when a path contains a newline or '#'.
  const names = deletes
    .map(({ file }) =>
      JSON.stringify([
        file.path,
        file.format,
        file.content,
        file.fileSize?.toString(),
        file.recordCount?.toString(),
        file.contentOffset?.toString(),
        file.contentSize?.toString(),
        file.referencedDataFile,
        file.equalityIds?.toSorted((a, b) => a - b),
      ]),
    )
    .sort();
  return createHash('sha256').update(JSON.stringify(names)).digest('base64url').slice(0, 27);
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
  const { concurrency, signal } = options;
  signal?.throwIfAborted();
  const isVector = ({ deletes: [first, ...others] }: FileScanTask): boolean =>
    first?.file.format === 'PUFFIN' && others.length === 0;
  const result = await readIcebergVectors(tasks.filter(isVector), options.io, concurrency, signal);
  signal?.throwIfAborted();
  const scans = tasks.filter((task) => !isVector(task));
  // Share delete readers within a group and release its row masks before starting the next one.
  for (let start = 0; start < scans.length; start += concurrency) {
    signal?.throwIfAborted();
    await scanDeletedRows(table, scans.slice(start, start + concurrency), result, signal);
  }
  return result;
}

interface KeptRows {
  readonly count: number;
  readonly bits: Uint8Array;
}

function rowMask({ path, recordCount }: FileScanTask['file']): KeptRows {
  const count = Number(recordCount);
  if (!Number.isSafeInteger(count) || count < 0) {
    throw new XTableError('CORRUPT_DATA', `Invalid record count for ${path}: ${recordCount}`);
  }
  return { count, bits: new Uint8Array(Math.ceil(count / 8)) };
}

/** Finds rows that position and equality deletes remove: the ones that a scan leaves out. */
async function scanDeletedRows(
  table: IcebergTable,
  tasks: readonly FileScanTask[],
  result: Map<string, DeletedRows>,
  signal: AbortSignal | undefined,
): Promise<void> {
  const kept = new Map(tasks.map(({ file }) => [file.path, rowMask(file)] as const));
  for await (const { rowCount, columns } of table.scanColumns(
    { columns: ['_file', '_pos'], ...(signal && { signal }) },
    tasks,
  )) {
    signal?.throwIfAborted();
    const files = columns['_file'] ?? [];
    const positions = columns['_pos'] ?? [];
    for (let row = 0; row < rowCount; row++) {
      const path = String(files[row]);
      const { count, bits } = defined(kept.get(path), 'scanned data file');
      const position = Number(defined(positions[row], 'scanned row position'));
      if (!Number.isSafeInteger(position) || position < 0 || position >= count) {
        throw new XTableError('CORRUPT_DATA', `Invalid row position for ${path}: ${position}`);
      }
      // The byte index can exceed the range of a 32-bit shift.
      const index = Math.floor(position / 8);
      const previous = bits[index] ?? 0;
      const mask = 1 << (position % 8);
      if (previous & mask) {
        throw new XTableError('CORRUPT_DATA', `Duplicate row position for ${path}: ${position}`);
      }
      bits[index] = previous | mask;
    }
  }
  for (const [path, rows] of kept) {
    signal?.throwIfAborted();
    const { bytes, cardinality } = encodeDeletionVector(deletedPositions(rows));
    result.set(path, { frame: bytes, count: cardinality });
  }
}

function* deletedPositions({ count, bits }: KeptRows): Generator<bigint, void, unknown> {
  for (let index = 0; index < bits.length; index++) {
    const byte = bits[index] ?? 0;
    if (byte === 0xff) {
      continue;
    }
    const start = index * 8;
    for (let bit = 0; bit < 8 && start + bit < count; bit++) {
      if ((byte & (1 << bit)) === 0) {
        yield BigInt(start + bit);
      }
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
  await target.create(
    key,
    Buffer.concat([Uint8Array.of(formatVersion), ...filled.map(([, { frame }]) => frame)]),
  );
  return { key, vectors };
}
