import { decodeDeletionVector } from 'iceberg-typescript/puffin';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type { FileScanTask } from 'iceberg-typescript/table';
import { unframeBitmap } from './binary.js';
import { XTableError, defined } from './errors.js';

/** Deleted row positions of one data file in the frame that both formats store. */
export interface DeletedRows {
  readonly frame: Uint8Array;
  readonly count: bigint;
}

export type DeleteFile = FileScanTask['deletes'][number]['file'];

/** Checks a frame and the number of rows in it. */
export function deletedRows(frame: Uint8Array, expected: bigint, label: string): DeletedRows {
  unframeBitmap(frame, label);
  const { cardinality } = decodeDeletionVector(frame);
  if (cardinality !== expected) {
    throw new XTableError(
      'CORRUPT_DATA',
      `Expected ${expected} deleted rows in ${label}, found ${cardinality}`,
    );
  }
  return { frame, count: cardinality };
}

/** Reads a deletion vector of an Iceberg table. */
export async function readIcebergVector(
  vector: DeleteFile,
  io: WritableFileIO,
  signal?: AbortSignal,
): Promise<DeletedRows> {
  const offset = Number(defined(vector.contentOffset, `blob offset in ${vector.path}`));
  const length = Number(defined(vector.contentSize, `blob size in ${vector.path}`));
  const frame = io.readRange
    ? await io.readRange(vector.path, BigInt(offset), length, vector.fileSize, signal)
    : (await io.read(vector.path, signal)).subarray(offset, offset + length);
  return deletedRows(frame, vector.recordCount, vector.path);
}

export function containsRows(larger: DeletedRows, smaller: DeletedRows): boolean {
  if (smaller.count > larger.count) {
    return false;
  }
  const rows = decodeDeletionVector(larger.frame);
  for (const position of decodeDeletionVector(smaller.frame).positions()) {
    if (!rows.has(position)) {
      return false;
    }
  }
  return true;
}
