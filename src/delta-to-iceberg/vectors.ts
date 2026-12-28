import type { AddFile } from 'delta-typescript';
import { checkBitmapMagic, decodeZ85, frameBitmap, vectorPath } from '../binary.js';
import { deletedRows } from '../deletion-vectors.js';
import type { DeletedRows } from '../deletion-vectors.js';
import { XTableError } from '../errors.js';
import type { DeltaStore } from '../delta-store.js';

export type DeletionVector = NonNullable<AddFile['deletionVector']>;

export async function readDeletedRows(
  source: DeltaStore,
  file: AddFile,
  vector: DeletionVector,
  signal?: AbortSignal,
): Promise<DeletedRows> {
  const label = `the deletion vector of ${file.path}`;
  const frame = await readFrame(source, vector, label, signal);
  return deletedRows(frame, BigInt(vector.cardinality), label);
}

async function readFrame(
  source: DeltaStore,
  vector: DeletionVector,
  label: string,
  signal: AbortSignal | undefined,
): Promise<Uint8Array> {
  const { storageType, pathOrInlineDv } = vector;
  const size = Number(vector.sizeInBytes);
  if (storageType === 'i') {
    // Z85 works on groups of four bytes, so the text can hold a few bytes of padding.
    const bitmap = decodeZ85(pathOrInlineDv).subarray(0, size);
    checkBitmapMagic(bitmap, label);
    return frameBitmap(bitmap);
  }
  if (storageType !== 'u' && storageType !== 'p') {
    throw new XTableError('UNSUPPORTED_FEATURE', `Unknown storage type '${storageType}' for ${label}`);
  }
  const path = storageType === 'u' ? vectorPath(pathOrInlineDv) : pathOrInlineDv;
  // The offset points at the length, which comes before the bitmap and its checksum.
  return source.vectorReader(vector, path, signal)(Number(vector.offset ?? 1), size + 8);
}

/** Identifies the content of a deletion vector. Files are immutable, so equal keys mean equal rows. */
export function vectorKey(vector: DeletionVector | null | undefined): string | undefined {
  // Numbers from a checkpoint are bigints, and numbers from a commit file are not.
  return vector
    ? JSON.stringify([
        vector.storageType,
        vector.pathOrInlineDv,
        vector.offset ?? null,
        String(vector.sizeInBytes),
        String(vector.cardinality),
      ])
    : undefined;
}
