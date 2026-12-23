import { randomUUID } from 'node:crypto';
import { FileContent } from 'iceberg-typescript/manifests';
import { encodeParquet } from 'iceberg-typescript/parquet';
import { decodeDeletionVector, encodePuffin } from 'iceberg-typescript/puffin';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type { DeleteFileDescriptor } from 'iceberg-typescript/table';
import { mapConcurrent } from '../concurrency.js';
import { defined } from '../errors.js';
import { joinLocation } from '../locations.js';
import type { DeletedRows } from '../deletion-vectors.js';

/** Files that this package adds below the `data` folder of a table start with this name. */
export const deleteFilePrefix = 'xtable-';

// Reserved field IDs from the Iceberg specification.
const filePathField = { id: 2147483546, name: 'file_path', required: true, type: 'string' } as const;
const positionField = { id: 2147483545, name: 'pos', required: true, type: 'long' } as const;
const rowPositionId = 2147483645;

export interface FileDeletes {
  readonly path: string;
  readonly partition: Readonly<Record<string, unknown>>;
  readonly specId: number;
  readonly rows: DeletedRows;
}

export interface DeleteWriter {
  readonly io: WritableFileIO;
  readonly location: string;
  readonly formatVersion: number;
  readonly concurrency: number;
  readonly signal: AbortSignal | undefined;
}

/** Writes deleted rows in the layout of the table's format version. */
export async function writeDeletes(
  files: readonly FileDeletes[],
  writer: DeleteWriter,
): Promise<DeleteFileDescriptor[]> {
  if (files.length === 0) {
    return [];
  }
  return writer.formatVersion >= 3
    ? writeVectors(files, writer)
    : mapConcurrent(files, writer.concurrency, (file) => writePositions(file, writer));
}

async function writeVectors(
  files: readonly FileDeletes[],
  { io, location, signal }: DeleteWriter,
): Promise<DeleteFileDescriptor[]> {
  const puffin = encodePuffin(
    files.map(({ path, rows }) => ({
      type: 'deletion-vector-v1',
      fields: [rowPositionId],
      'snapshot-id': -1n,
      'sequence-number': -1n,
      data: rows.frame,
      properties: { 'referenced-data-file': path, cardinality: String(rows.count) },
    })),
  );
  const path = deleteLocation(location, 'puffin');
  await io.write(path, puffin.bytes, signal);
  return files.map((file, index) => {
    const blob = defined(puffin.blobs[index], 'deletion vector blob');
    return {
      content: FileContent.PositionDeletes,
      format: 'PUFFIN',
      path,
      fileSize: puffin.bytes.length,
      recordCount: file.rows.count,
      referencedDataFile: file.path,
      contentOffset: blob.offset,
      contentSize: blob.length,
      partition: { ...file.partition },
      specId: file.specId,
    };
  });
}

async function writePositions(
  { path: dataFile, partition, specId, rows }: FileDeletes,
  { io, location, signal }: DeleteWriter,
): Promise<DeleteFileDescriptor> {
  const positions = Array.from(decodeDeletionVector(rows.frame).positions(), (position) => ({
    file_path: dataFile,
    pos: position,
  }));
  const schema = { type: 'struct', 'schema-id': 0, fields: [filePathField, positionField] } as const;
  const bytes = encodeParquet(schema, positions, {}, true);
  const path = deleteLocation(location, 'deletes.parquet');
  await io.write(path, bytes, signal);
  return {
    content: FileContent.PositionDeletes,
    format: 'PARQUET',
    path,
    fileSize: bytes.length,
    recordCount: rows.count,
    referencedDataFile: dataFile,
    partition: { ...partition },
    specId,
  };
}

function deleteLocation(location: string, extension: string): string {
  return joinLocation(location, `data/${deleteFilePrefix}${randomUUID()}.${extension}`);
}
