import type { AddFile } from 'delta-typescript';
import { decodeDeletionVector } from 'iceberg-typescript/puffin';
import { checkBitmapMagic, decodeZ85, frameBitmap, unframeBitmap } from '../binary.js';
import { XTableError } from '../errors.js';
import type { DeltaSource } from './source.js';

export type DeletionVector = NonNullable<AddFile['deletionVector']>;

/** Deleted rows of one data file, framed as both formats store them. */
export interface DeletedRows {
  readonly frame: Uint8Array;
  readonly count: bigint;
}

export async function readDeletedRows(
  source: DeltaSource,
  file: AddFile,
  vector: DeletionVector,
  signal?: AbortSignal,
): Promise<DeletedRows> {
  const label = `the deletion vector of ${file.path}`;
  const frame = await readFrame(source, vector, label, signal);
  const { cardinality } = decodeDeletionVector(frame);
  if (cardinality !== BigInt(vector.cardinality)) {
    throw new XTableError(
      'CORRUPT_DATA',
      `Expected ${vector.cardinality} deleted rows in ${label}, found ${cardinality}`,
    );
  }
  return { frame, count: cardinality };
}

async function readFrame(
  source: DeltaSource,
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
  const frame = await source.vectorReader(vector, path, signal)(Number(vector.offset ?? 1), size + 8);
  unframeBitmap(frame, label);
  return frame;
}

const encodedUuidLength = 20;

/** Expands a relative deletion vector reference: an optional folder, then a Z85 encoded UUID. */
function vectorPath(reference: string): string {
  const prefix = reference.slice(0, -encodedUuidLength);
  const hex = Buffer.from(decodeZ85(reference.slice(-encodedUuidLength))).toString('hex');
  const uuid = hex.replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, '$1-$2-$3-$4-$5');
  return `${prefix === '' ? '' : `${prefix}/`}deletion_vector_${uuid}.bin`;
}

/** Identifies the content of a deletion vector. Files are immutable, so equal keys mean equal rows. */
export function vectorKey(vector: DeletionVector | null | undefined): string | undefined {
  // Numbers from a checkpoint are bigints, and numbers from a commit file are not.
  return vector
    ? [vector.storageType, vector.pathOrInlineDv, vector.offset ?? '', vector.cardinality].join(' ')
    : undefined;
}
