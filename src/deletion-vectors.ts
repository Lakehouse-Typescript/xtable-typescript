import { decodeDeletionVector } from 'iceberg-typescript/puffin';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type { FileScanTask } from 'iceberg-typescript/table';
import { unframeBitmap } from './binary.js';
import { mapConcurrent } from './concurrency.js';
import { XTableError, defined } from './errors.js';

/** Deleted row positions of one data file in the frame that both formats store. */
export interface DeletedRows {
  readonly frame: Uint8Array;
  readonly count: bigint;
}

export type DeleteFile = FileScanTask['deletes'][number]['file'];

const decoded = new WeakMap<DeletedRows, ReturnType<typeof decodeDeletionVector>>();

export function bitmap(rows: DeletedRows) {
  return decoded.get(rows) ?? decodeDeletionVector(rows.frame);
}

export function checkPositions(rows: DeletedRows, recordCount: bigint, path: string): void {
  // Seeking to the first invalid position avoids expanding valid dense bitmaps.
  for (const position of bitmap(rows).positions(recordCount)) {
    if (position >= recordCount) {
      throw new XTableError(
        'CORRUPT_DATA',
        `Deletion vector position ${position} outside ${path} (${recordCount} rows)`,
      );
    }
  }
}

/** Checks a frame and the number of rows in it. */
export function deletedRows(frame: Uint8Array, expected: bigint, label: string): DeletedRows {
  unframeBitmap(frame, label);
  let vector: ReturnType<typeof decodeDeletionVector>;
  try {
    vector = decodeDeletionVector(frame);
  } catch (cause) {
    throw new XTableError('CORRUPT_DATA', `Invalid deletion vector in ${label}`, { cause });
  }
  const { cardinality } = vector;
  if (cardinality !== expected) {
    throw new XTableError(
      'CORRUPT_DATA',
      `Expected ${expected} deleted rows in ${label}, found ${cardinality}`,
    );
  }
  const rows = { frame, count: cardinality };
  decoded.set(rows, vector);
  return rows;
}

interface Blob {
  readonly file: FileScanTask['file'];
  readonly vector: DeleteFile;
  readonly offset: bigint;
  readonly end: bigint;
}

function blob(file: FileScanTask['file'], vector: DeleteFile): Blob {
  const offset = defined(vector.contentOffset, `blob offset in ${vector.path}`);
  const size = defined(vector.contentSize, `blob size in ${vector.path}`);
  const end = offset + size;
  if (
    vector.referencedDataFile !== file.path ||
    offset < 0n ||
    size < 20n ||
    size > 0x7fffffffn ||
    end > vector.fileSize ||
    file.recordCount < 0n
  ) {
    throw new XTableError('CORRUPT_DATA', `Invalid deletion vector for ${file.path} in ${vector.path}`);
  }
  return { file, vector, offset, end };
}

interface Read {
  readonly path: string;
  readonly fileSize: bigint;
  readonly offset: bigint;
  end: bigint;
  readonly blobs: Blob[];
}

// Puffin writers commonly place one blob per data file in a single object.
// Only join adjacent ranges, so a sparse request still reads exactly its blobs.
function reads(tasks: readonly FileScanTask[], ranges: boolean): Read[] {
  const byPath = new Map<string, Blob[]>();
  for (const { file, deletes } of tasks) {
    const vector = defined(deletes[0], 'deletion vector').file;
    const blobs = byPath.get(vector.path) ?? [];
    blobs.push(blob(file, vector));
    byPath.set(vector.path, blobs);
  }
  const result: Read[] = [];
  for (const [path, blobs] of byPath) {
    let group: Read | undefined;
    for (const item of blobs.sort((a, b) => Number(a.offset - b.offset))) {
      const {
        offset,
        end,
        vector: { fileSize },
      } = item;
      if (group && (group.fileSize !== fileSize || offset < group.end)) {
        throw new XTableError('CORRUPT_DATA', `Inconsistent deletion vector ranges in ${path}`);
      }
      if (!group || (ranges && (offset !== group.end || end - group.offset > 8_388_608n))) {
        group = { path, fileSize, offset, end, blobs: [] };
        result.push(group);
      }
      group.end = end;
      group.blobs.push(item);
    }
  }
  return result;
}

/** Reads the vectors once per contiguous range or once per whole Puffin object. */
export async function readIcebergVectors(
  tasks: readonly FileScanTask[],
  io: WritableFileIO,
  concurrency: number,
  signal?: AbortSignal,
): Promise<Map<string, DeletedRows>> {
  const found = new Map<string, DeletedRows>();
  if (!tasks.length) {
    return found;
  }
  await mapConcurrent(
    reads(tasks, !!io.readRange),
    concurrency,
    async ({ path, fileSize, offset, end, blobs }) => {
      signal?.throwIfAborted();
      const start = io.readRange ? offset : 0n;
      const bytes = io.readRange
        ? await io.readRange(path, offset, Number(end - offset), fileSize, signal)
        : await io.read(path, signal);
      signal?.throwIfAborted();
      if (BigInt(bytes.byteLength) !== (io.readRange ? end - offset : fileSize)) {
        throw new XTableError('CORRUPT_DATA', `Unexpected deletion vector read length in ${path}`);
      }
      for (const item of blobs) {
        const range = bytes.subarray(Number(item.offset - start), Number(item.end - start));
        const rows = deletedRows(
          io.readRange || bytes.length === range.length ? range : Buffer.from(range),
          item.vector.recordCount,
          path,
        );
        checkPositions(rows, item.file.recordCount, item.file.path);
        found.set(item.file.path, rows);
      }
    },
  );
  return new Map(tasks.map(({ file }) => [file.path, defined(found.get(file.path), 'deletion vector')]));
}

export function containsRows(larger: DeletedRows, smaller: DeletedRows): boolean {
  if (smaller.count > larger.count) {
    return false;
  }
  if (smaller.count === larger.count && Buffer.compare(larger.frame, smaller.frame) === 0) {
    return true;
  }
  const rows = bitmap(larger);
  for (const position of bitmap(smaller).positions()) {
    if (!rows.has(position)) {
      return false;
    }
  }
  return true;
}
