import { scheduler } from 'node:timers/promises';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import {
  type parquetTypes,
  parquetWriteByte,
  parquetWriteFile,
  parquetWriteFragments,
} from 'parquet-typescript/internal';
import { bitmap, type DeletedRows } from '../deletion-vectors.js';
import { defined, XTableError } from '../errors.js';
import { positionDeleteSchema } from '../iceberg-schema.js';

const groupRows = 65_536;
const properties = {
  'write.parquet.page-row-limit': String(groupRows),
  'write.parquet.page-index-enabled': 'false',
};

// The public Parquet stream writer assigns sequential IDs. Iceberg requires its
// reserved IDs even when the delete file contains only these two columns.
const [file, pos] = positionDeleteSchema.fields;
const schema: parquetTypes.SchemaElement[] = [
  { name: 'table', num_children: 2 },
  {
    name: file.name,
    field_id: file.id,
    repetition_type: 'REQUIRED',
    type: 'BYTE_ARRAY',
    logical_type: { type: 'STRING' },
    converted_type: 'UTF8',
  },
  { name: pos.name, field_id: pos.id, repetition_type: 'REQUIRED', type: 'INT64' },
];

/** Reuse the two columns after each group has been encoded. Bitmap order is already ascending. */
function* groups(dataFile: string, rows: DeletedRows) {
  const capacity = rows.count > groupRows ? groupRows : Number(rows.count);
  const paths = new Array<string>(capacity).fill(dataFile);
  const positions = new BigInt64Array(capacity);
  let count = 0;
  const encode = () => {
    paths.length = count;
    return parquetWriteFragments.encodeColumnFragment({
      schema,
      properties,
      count,
      columns: [
        { name: file.name, data: paths },
        { name: pos.name, data: positions.subarray(0, count) },
      ],
    });
  };
  for (const position of bitmap(rows).positions()) {
    positions[count++] = position;
    if (count === capacity) {
      yield encode();
      count = 0;
    }
  }
  if (count) {
    yield encode();
  }
}

/** Write one v2 delete file, with a single footer covering all its row groups. */
export async function writePositionFile(
  io: WritableFileIO,
  path: string,
  dataFile: string,
  rows: DeletedRows,
  signal?: AbortSignal,
): Promise<number> {
  signal?.throwIfAborted();
  const bytes = new parquetWriteByte.ByteWriter();
  const writer = new parquetWriteFile.ParquetWriter({ writer: bytes, schema, codec: 'SNAPPY' });
  const staged = rows.count > groupRows ? await io.createWriter?.(path, signal) : undefined;
  try {
    signal?.throwIfAborted();
    for (const fragment of groups(dataFile, rows)) {
      const count = Number(fragment.group.num_rows);
      // Rebase page offsets to this file before draining the encoded bytes.
      defined(
        parquetWriteFragments.appendColumnFragments(
          writer,
          [fragment],
          count,
          BigInt(fragment.bytes.length),
          false,
        ),
        'position delete row group',
      );
      if (writer.rowCount < rows.count) {
        if (staged) {
          await staged.append(bytes.drain());
        } else {
          await scheduler.yield();
        }
        signal?.throwIfAborted();
      }
    }
    if (writer.rowCount !== rows.count) {
      throw new XTableError('CORRUPT_DATA', `Unexpected number of deleted positions for ${dataFile}`);
    }
    writer.finish();
    const size = bytes.position;
    if (staged) {
      await staged.append(bytes.drain());
      signal?.throwIfAborted();
      await staged.finish();
      signal?.throwIfAborted();
    } else {
      await io.write(path, new Uint8Array(bytes.takeBuffer()), signal);
    }
    return size;
  } catch (error) {
    await staged?.abort().catch(() => {});
    throw error;
  }
}
