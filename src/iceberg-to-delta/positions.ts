import { FileContent } from 'iceberg-typescript/manifests';
import { decodeParquetFile } from 'iceberg-typescript/parquet';
import { encodeDeletionVector } from 'iceberg-typescript/puffin';
import { localFileIO, type FileIO, type RangeFile } from 'iceberg-typescript/storage';
import type { FileScanTask } from 'iceberg-typescript/table';
import { mapConcurrent } from '../concurrency.js';
import type { DeleteFile, DeletedRows } from '../deletion-vectors.js';
import { XTableError, defined } from '../errors.js';
import { positionDeleteSchema } from '../iceberg-schema.js';
import { hasScheme } from '../locations.js';
import type { DeleteReadOptions } from './deletes.js';
import { RowMask } from './row-mask.js';

/** Keep tasks that require value comparisons or path resolution on Iceberg's scan path. */
export function canReadPositions(task: FileScanTask, io: FileIO): boolean {
  return (
    task.deletes.length > 0 &&
    task.deletes.every(
      ({ file }) =>
        file.content === FileContent.PositionDeletes &&
        file.format !== 'PUFFIN' &&
        !file.keyMetadata?.length &&
        !file.legacyAbsolutePaths &&
        (io !== localFileIO || !hasScheme(file.path) || /^file:/i.test(file.path)),
    )
  );
}

class Positions {
  #sparse: bigint[] = [];
  #dense?: RowMask;

  pending = 0;

  constructor(readonly file: FileScanTask['file']) {
    if (file.recordCount < 0n) {
      throw new XTableError('CORRUPT_DATA', `Invalid record count for ${file.path}: ${file.recordCount}`);
    }
  }

  add(position: bigint): void {
    const { path, recordCount } = this.file;
    if (position >= recordCount) {
      throw new XTableError(
        'CORRUPT_DATA',
        `Delete position ${position} outside ${path} (${recordCount} rows)`,
      );
    }
    if (this.#dense) {
      this.#dense.mark(Number(position));
      return;
    }
    this.#sparse.push(position);
    // Switch once a bit per row costs no more than eight bytes per position.
    if (this.#sparse.length * 64 >= recordCount) {
      this.#dense = new RowMask(this.file);
      for (const pos of this.#sparse) {
        this.#dense.mark(Number(pos));
      }
      this.#sparse = [];
    }
  }

  encode(): DeletedRows {
    // The vector encoder unions overlapping positions across files.
    const { bytes, cardinality } = encodeDeletionVector(this.#dense?.positions('marked') ?? this.#sparse);
    return { frame: bytes, count: cardinality };
  }
}

interface Group {
  readonly file: DeleteFile;
  readonly targets: Map<string, Positions>;
}

/** A shared delete file may apply to only a subset of the planned data files. */
export async function readPositionDeletes(
  tasks: readonly FileScanTask[],
  { io, concurrency, signal }: DeleteReadOptions,
  result: Map<string, DeletedRows>,
): Promise<void> {
  const groups = new Map<string, Group>();
  for (const { file: data, deletes } of tasks) {
    const positions = new Positions(data);
    for (const { file } of deletes) {
      let group = groups.get(file.path);
      if (!group) {
        group = { file, targets: new Map() };
        groups.set(file.path, group);
      }
      if (
        group.file.format !== file.format ||
        group.file.recordCount !== file.recordCount ||
        group.file.fileSize !== file.fileSize ||
        group.file.referencedDataFile !== file.referencedDataFile ||
        (file.referencedDataFile != null && file.referencedDataFile !== data.path)
      ) {
        throw new XTableError('CORRUPT_DATA', `Inconsistent position delete metadata for ${file.path}`);
      }
      if (!group.targets.has(data.path)) {
        group.targets.set(data.path, positions);
        positions.pending++;
      }
    }
  }
  // Release a data file's scratch space as soon as its last delete file finishes.
  const encoded = new Map<string, DeletedRows>();
  await mapConcurrent([...groups.values()], concurrency, async (group) => {
    await readGroup(group, io, signal);
    for (const [path, positions] of group.targets) {
      signal?.throwIfAborted();
      if (--positions.pending === 0) {
        encoded.set(path, positions.encode());
      }
    }
    group.targets.clear();
  });
  for (const { file } of tasks) {
    result.set(file.path, defined(encoded.get(file.path), 'encoded position deletes'));
  }
}

async function ranges({ path, fileSize }: DeleteFile, io: FileIO, signal?: AbortSignal): Promise<RangeFile> {
  const size = Number(fileSize);
  if (!Number.isSafeInteger(size) || size < 12) {
    throw new XTableError('CORRUPT_DATA', `Invalid position delete file size for ${path}: ${fileSize}`);
  }
  const readRange = io.readRange?.bind(io);
  if (!readRange) {
    const bytes = await io.read(path, signal);
    signal?.throwIfAborted();
    if (bytes.byteLength !== size) {
      throw new XTableError('CORRUPT_DATA', `Unexpected position delete file size in ${path}`);
    }
    return { size, read: async (offset, length) => bytes.subarray(offset, offset + length) };
  }
  return {
    size,
    async read(offset, length) {
      signal?.throwIfAborted();
      const bytes = await readRange(path, BigInt(offset), length, fileSize, signal);
      signal?.throwIfAborted();
      if (bytes.byteLength !== length) {
        throw new XTableError('CORRUPT_DATA', `Unexpected position delete read length in ${path}`);
      }
      return bytes;
    },
  };
}

async function positionRows(file: DeleteFile, io: FileIO, signal?: AbortSignal) {
  const source = await ranges(file, io, signal);
  if (file.format === 'AVRO') {
    const { decodeAvroFile } = await import('iceberg-typescript/avro');
    return decodeAvroFile(source, positionDeleteSchema);
  }
  if (file.format === 'ORC') {
    const { decodeOrcFile } = await import('iceberg-typescript/orc');
    return decodeOrcFile(source, positionDeleteSchema);
  }
  return decodeParquetFile(source, positionDeleteSchema, signal ? { parquetReadSignal: signal } : {});
}

async function readGroup({ file, targets }: Group, io: FileIO, signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  let count = 0n;
  try {
    const rows = await positionRows(file, io, signal);
    for await (const { file_path: path, pos } of rows) {
      signal?.throwIfAborted();
      if (
        typeof path !== 'string' ||
        !path ||
        typeof pos !== 'bigint' ||
        pos < 0n ||
        (file.referencedDataFile != null && file.referencedDataFile !== path)
      ) {
        throw new XTableError('CORRUPT_DATA', `Invalid position delete row in ${file.path}`);
      }
      count++;
      targets.get(path)?.add(pos);
    }
  } catch (cause) {
    signal?.throwIfAborted();
    throw cause;
  }
  if (count !== file.recordCount) {
    throw new XTableError(
      'CORRUPT_DATA',
      `Expected ${file.recordCount} deletes in ${file.path}, found ${count}`,
    );
  }
}
