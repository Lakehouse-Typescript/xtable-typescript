import type { AddFile } from 'delta-typescript';
import { checkBitmapMagic, decodeZ85, frameBitmap, vectorPath } from '../binary.js';
import { deletedRows } from '../deletion-vectors.js';
import type { DeletedRows } from '../deletion-vectors.js';
import { XTableError, defined } from '../errors.js';
import { mapConcurrent } from '../concurrency.js';
import type { RangeReader } from '../parquet/footer.js';
import type { DeltaStore } from '../delta-store.js';

export type DeletionVector = NonNullable<AddFile['deletionVector']>;

interface Blob {
  readonly file: AddFile;
  readonly label: string;
  readonly offset: number;
  readonly end: number;
  readonly count: bigint;
}

interface Container {
  readonly read: RangeReader;
  readonly blobs: Blob[];
  checked?: Promise<void>;
}

interface Group {
  readonly container: Container;
  readonly offset: number;
  end: number;
  readonly blobs: Blob[];
}

// Delta packs length-prefixed frames after the one-byte file version.
// Keep sparse reads narrow, including when a checkpoint lists files out of order.
function contiguous(containers: Map<string, Container>): Group[] {
  const result: Group[] = [];
  for (const container of containers.values()) {
    let group: Group | undefined;
    let previous: Blob | undefined;
    for (const blob of container.blobs.sort((a, b) => a.offset - b.offset)) {
      const duplicate = previous && blob.offset === previous.offset && blob.end === previous.end;
      if (previous && blob.offset < previous.end && !duplicate) {
        throw new XTableError('CORRUPT_DATA', `Overlapping ranges in ${blob.label}`);
      }
      if (!group || (!duplicate && (blob.offset !== group.end || blob.end - group.offset > 8_388_608))) {
        group = { container, offset: blob.offset, end: blob.end, blobs: [] };
        result.push(group);
      }
      group.end = blob.end;
      group.blobs.push(blob);
      previous = blob;
    }
  }
  return result;
}

async function readGroup(
  { container, offset, end, blobs }: Group,
  rows: Map<AddFile, DeletedRows>,
  signal?: AbortSignal,
): Promise<void> {
  signal?.throwIfAborted();
  const { read } = container;
  const { label } = defined(blobs[0], 'deletion vector');
  const start = offset === 1 ? 0 : offset;
  let first: Promise<Uint8Array> | undefined;
  if (!container.checked) {
    const header = read(0, start === 0 ? end : 1);
    if (start === 0) {
      first = header;
    }
    container.checked = header.then((bytes) => {
      signal?.throwIfAborted();
      if (bytes[0] !== 1) {
        throw new XTableError('UNSUPPORTED_FEATURE', `Unknown file version in ${label}`);
      }
    });
  }
  await container.checked;
  signal?.throwIfAborted();
  const bytes = await (first ?? read(start, end - start));
  signal?.throwIfAborted();
  if (bytes.length !== end - start) {
    throw new XTableError('CORRUPT_DATA', `Unexpected read length in ${label}`);
  }
  for (const blob of blobs) {
    const frame = bytes.subarray(blob.offset - start, blob.end - start);
    rows.set(blob.file, deletedRows(frame, blob.count, blob.label));
  }
}

/** Reads all vectors in one plan, sharing version checks and contiguous ranges. */
export async function readDeltaVectors(
  source: DeltaStore,
  files: readonly AddFile[],
  concurrency: number,
  signal?: AbortSignal,
): Promise<Map<AddFile, DeletedRows>> {
  signal?.throwIfAborted();
  const containers = new Map<string, Container>();
  const rows = new Map<AddFile, DeletedRows>();
  for (const file of files) {
    const vector = file.deletionVector;
    if (!vector) {
      continue;
    }
    const label = `the deletion vector of ${file.path}`;
    const { storageType, pathOrInlineDv } = vector;
    const size = Number(vector.sizeInBytes);
    if (!Number.isSafeInteger(size) || size < 12 || size > 0x7fffffff) {
      throw new XTableError('CORRUPT_DATA', `Invalid bitmap size in ${label}`);
    }
    const count = BigInt(vector.cardinality);
    if (storageType === 'i') {
      if (pathOrInlineDv.length !== Math.ceil(size / 4) * 5) {
        throw new XTableError('CORRUPT_DATA', `Invalid inline length in ${label}`);
      }
      // Z85 works on groups of four bytes, so the text can hold a few bytes of padding.
      const bitmap = decodeZ85(pathOrInlineDv).subarray(0, size);
      checkBitmapMagic(bitmap, label);
      rows.set(file, deletedRows(frameBitmap(bitmap), count, label));
      continue;
    }
    if (storageType !== 'u' && storageType !== 'p') {
      throw new XTableError('UNSUPPORTED_FEATURE', `Unknown storage type '${storageType}' for ${label}`);
    }
    const offset = Number(vector.offset ?? 1);
    if (!Number.isSafeInteger(offset) || offset < 1 || offset > 0x7fffffff) {
      throw new XTableError('CORRUPT_DATA', `Invalid byte range in ${label}`);
    }
    const key = storageType + pathOrInlineDv;
    let container = containers.get(key);
    if (!container) {
      const path = storageType === 'u' ? vectorPath(pathOrInlineDv) : pathOrInlineDv;
      container = { read: source.vectorReader(vector, path, signal), blobs: [] };
      containers.set(key, container);
    }
    container.blobs.push({ file, label, offset, end: offset + size + 8, count });
  }
  await mapConcurrent(contiguous(containers), concurrency, (group) => readGroup(group, rows, signal));
  return rows;
}

/** Identifies the content of a deletion vector. Files are immutable, so equal keys mean equal rows. */
export function vectorKey(vector: DeletionVector | null | undefined): string | undefined {
  // Numbers from a checkpoint are bigints, and numbers from a commit file are not.
  return vector
    ? JSON.stringify([
        vector.storageType,
        vector.pathOrInlineDv,
        vector.offset == null ? null : Number(vector.offset),
        String(vector.sizeInBytes),
        String(vector.cardinality),
      ])
    : undefined;
}
