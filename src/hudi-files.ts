import { open, realpath } from 'node:fs/promises';
import { join } from 'node:path';
import type { HudiTable, HudiType } from 'hudi-typescript';
import type { Field, Primitive } from 'iceberg-typescript/metadata';
import type { IcebergTable } from 'iceberg-typescript/table';
import { sameFields } from './delta-to-iceberg/schema.js';
import { mapConcurrent } from './concurrency.js';
import { XTableError } from './errors.js';
import { localLocation, pathWithin } from './locations.js';
import { ignoreOtherColumns } from './name-mapping.js';
import type { NameMapping } from './name-mapping.js';
import { ColumnIndex } from './parquet/column-index.js';
import { readFooter } from './parquet/footer.js';
import { checkReadable } from './delta-to-iceberg/readable.js';

export async function openHudi(directory: string, signal: AbortSignal | undefined) {
  const hudi = await import('hudi-typescript').catch((cause: unknown) => {
    if (
      cause instanceof Error &&
      'code' in cause &&
      cause.code === 'ERR_MODULE_NOT_FOUND' &&
      cause.message.includes("'hudi-typescript'")
    ) {
      throw new XTableError(
        'UNSUPPORTED_FEATURE',
        'Hudi sync needs hudi-typescript. Run npm install hudi-typescript',
        { cause },
      );
    }
    throw cause;
  });
  const table = await hudi.openTable(directory, signal ? { signal } : {}).catch((cause: unknown) => {
    if (hudi.getHudiErrorCode(cause) === 'TABLE_NOT_FOUND') {
      throw new XTableError('TABLE_NOT_FOUND', 'No Hudi table at ' + directory, { cause });
    }
    throw cause;
  });
  const props = table.properties;
  if (
    table.type !== 'copy-on-write' ||
    props['hoodie.table.bootstrap.base.path'] ||
    props['hoodie.datasource.write.drop.partition.columns'] === 'true' ||
    (props['hoodie.table.base.file.format'] ?? 'PARQUET').toUpperCase() !== 'PARQUET'
  ) {
    throw new XTableError(
      'UNSUPPORTED_FEATURE',
      'Hudi sync requires Copy-on-Write Parquet files with all data and partition columns stored in each file',
    );
  }
  return table;
}

function primitive(type: HudiType): Primitive {
  switch (type) {
    case 'boolean':
    case 'int':
    case 'long':
    case 'float':
    case 'double':
    case 'string':
    case 'binary':
    case 'date':
      return type;
    case 'timestamp':
    case 'timestamp_millis':
      return 'timestamptz';
    case 'timestamp_ntz':
    case 'timestamp_ntz_millis':
      return 'timestamp';
    default:
      if (typeof type !== 'string' && type.type === 'decimal' && type.precision <= 38) {
        return `decimal(${type.precision}, ${type.scale})`;
      }
      throw new XTableError(
        'UNSUPPORTED_FEATURE',
        `Unsupported Hudi column type: ${typeof type === 'string' ? type : type.type}`,
      );
  }
}

export function hudiFields(table: HudiTable, mirror?: IcebergTable): Field[] {
  const previous = mirror?.schema.fields ?? [];
  const ids = new Map(previous.map(({ name, id }) => [name, id]));
  let lastId = mirror?.metadata['last-column-id'] ?? 0;
  // Hudi can insert a column between existing fields. Its position is independent of its Iceberg ID.
  const fields = table.schema.fields.map(({ name, type, nullable }) => ({
    name,
    id: ids.get(name) ?? ++lastId,
    type: primitive(type),
    required: !nullable,
  }));
  if (mirror) {
    const retained = fields.filter((field) => ids.has(field.name));
    const addsRequired = fields.some((field) => !ids.has(field.name) && field.required);
    if (addsRequired || !sameFields(previous, retained)) {
      throw new XTableError(
        'UNSUPPORTED_FEATURE',
        'An existing mirror accepts nullable Hudi additions. Choose a new mirror for other schema changes.',
      );
    }
  }
  return fields;
}

interface BaseFile {
  readonly path: string;
  readonly rows?: bigint;
  readonly size?: number;
}
interface Planner {
  planBaseFiles?(options: { signal: AbortSignal | undefined }): Promise<readonly BaseFile[]>;
}

// Earlier Hudi readers expose the pinned snapshot through the two metadata columns.
// Never list a folder: it can contain obsolete versions of the same file group.
async function visibleFiles(
  table: HudiTable & Planner,
  signal: AbortSignal | undefined,
): Promise<readonly BaseFile[]> {
  if (table.planBaseFiles) {
    return table.planBaseFiles({ signal });
  }
  if (table.properties['hoodie.populate.meta.fields'] === 'false') {
    throw new XTableError(
      'UNSUPPORTED_FEATURE',
      'Hudi tables without metadata columns need a reader with planBaseFiles()',
    );
  }
  const counts = new Map<string, bigint>();
  for await (const { columns, rowCount } of table.scanColumnar({
    columns: ['_hoodie_partition_path', '_hoodie_file_name'],
    ...(signal ? { signal } : {}),
  })) {
    for (let i = 0; i < rowCount; i++) {
      const part = columns._hoodie_partition_path[i],
        name = columns._hoodie_file_name[i];
      if (typeof name !== 'string' || typeof part !== 'string' || name.includes('/')) {
        throw new XTableError('CORRUPT_DATA', 'Missing or invalid Hudi file metadata');
      }
      const path = part ? part + '/' + name : name;
      counts.set(path, (counts.get(path) ?? 0n) + 1n);
    }
  }
  return Array.from(counts, ([path, rows]) => ({ path, rows }));
}

export async function hudiFiles(
  table: HudiTable,
  directory: string,
  fields: Field[],
  concurrency: number,
  signal: AbortSignal | undefined,
) {
  const entries = await visibleFiles(table, signal);
  const seen = new Set<string>();
  const files = await mapConcurrent(entries, concurrency, async (entry) => {
    signal?.throwIfAborted();
    const { path } = entry;
    if (
      !path.endsWith('.parquet') ||
      path.includes('\\') ||
      path.split('/').some((p) => !p || p === '.' || p === '..' || p === '.hoodie')
    ) {
      throw new XTableError('UNREADABLE_FILE', 'Expected a table-relative Hudi Parquet path, got ' + path);
    }
    const full = join(directory, path);
    if (pathWithin(directory, full) === undefined || (await realpath(full)) !== full || seen.has(full)) {
      throw new XTableError('UNREADABLE_FILE', 'Expected a unique local file inside the Hudi table: ' + path);
    }
    seen.add(full);
    const handle = await open(full);
    try {
      const { size } = await handle.stat();
      const footer = await readFooter(
        async (offset, length) => {
          signal?.throwIfAborted();
          const { buffer, bytesRead } = await handle.read(Buffer.allocUnsafe(length), 0, length, offset);
          return buffer.subarray(0, bytesRead);
        },
        size,
        path,
      );
      if (
        (entry.rows !== undefined && entry.rows !== footer.rows) ||
        (entry.size !== undefined && entry.size !== size)
      ) {
        throw new XTableError('UNREADABLE_FILE', 'Hudi snapshot and Parquet file disagree: ' + path);
      }
      const columns = new ColumnIndex(footer.columns);
      for (const field of fields) {
        const node = columns.byName(field.name);
        // Older files can omit an added nullable field. Partitions must stay self-contained.
        if (!node && !field.required && !table.partitionBy.includes(field.name)) {
          continue;
        }
        if (!node || (field.required && node.repetition !== 'required')) {
          throw new XTableError(
            'UNREADABLE_FILE',
            `Column '${field.name}' is missing or has incompatible nullability in ${path}`,
          );
        }
      }
      checkReadable(footer, path, { fields, match: 'name', storageNames: new Map() }, columns);
      return {
        columns: footer.columns,
        file: {
          path: localLocation(full),
          format: 'PARQUET' as const,
          fileSize: BigInt(size),
          recordCount: footer.rows,
          partition: {},
          specId: 0,
        },
      };
    } finally {
      await handle.close();
    }
  });
  let mapping: NameMapping = fields.map(({ id, name }) => ({ 'field-id': id, names: [name] }));
  for (const { columns } of files) {
    mapping = ignoreOtherColumns(mapping, columns);
  }
  return { mapping: JSON.stringify(mapping), files: files.map((item) => item.file) };
}
