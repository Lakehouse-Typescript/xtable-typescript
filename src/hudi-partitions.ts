import type { HudiTable } from 'hudi-typescript';
import type { Field, PartitionSpec } from 'iceberg-typescript/metadata';
import type { IcebergTable } from 'iceberg-typescript/table';
import { streamParquet, type RangeFile } from 'parquet-typescript';
import { XTableError } from './errors.js';

export const partitionMarker = 'xtable.target.partition-fields';

// A custom generator can mix SIMPLE and TIMESTAMP columns. Preserve only the declared identities.
function identityNames(table: HudiTable): string[] {
  const props = table.properties;
  const type = props['hoodie.table.keygenerator.type']?.toUpperCase().replace(/_AVRO$/, '');
  const generator = (
    props['hoodie.table.keygenerator.class'] ?? props['hoodie.datasource.write.keygenerator.class']
  )
    ?.replace(/^org\.apache\.hudi\.keygen\./, '')
    .replace(/(?:Avro)?KeyGenerator$/, '')
    .toUpperCase();
  const kind = type || generator;
  if (kind && !['SIMPLE', 'COMPLEX', 'CUSTOM'].includes(kind)) {
    return [];
  }
  const transforms = new Map<string, string>();
  for (const key of ['hoodie.datasource.write.partitionpath.field', 'hoodie.table.partition.fields']) {
    for (const part of props[key]?.split(',') ?? []) {
      const [name, transform] = part.trim().split(':');
      if (name && transform) {
        transforms.set(name, transform.toUpperCase());
      }
    }
  }
  return table.partitionBy.filter((name) => {
    const transform = transforms.get(name);
    return transform === 'SIMPLE' || (transform === undefined && kind !== 'CUSTOM');
  });
}

export function partitionFields(table: HudiTable, fields: Field[], mirror?: IcebergTable): Field[] {
  const byName = new Map(
    fields.filter((field) => typeof field.type === 'string').map((field) => [field.name, field]),
  );
  const candidates = identityNames(table).flatMap((name) => byName.get(name) ?? []);
  if (!mirror) {
    return candidates;
  }

  // Older mirrors use an empty spec. Keep their layout when they pick up new files.
  const spec = mirror.spec().fields;
  const names = spec.map((field) => field.name);
  const pinned = candidates.filter((field) => names.includes(field.name));
  if (
    (mirror.properties()[partitionMarker] ?? '[]') !== JSON.stringify(names) ||
    pinned.length !== spec.length ||
    spec.some(
      (field, index) =>
        field.transform !== 'identity' ||
        field['field-id'] !== 1000 + index ||
        field.name !== pinned[index]?.name ||
        field['source-id'] !== pinned[index]?.id,
    )
  ) {
    throw new XTableError('TARGET_CHANGED', 'The Iceberg partition spec differs from the synced Hudi layout');
  }
  return pinned;
}

function sameValue(left: unknown, right: unknown) {
  if (left instanceof Uint8Array && right instanceof Uint8Array) {
    return left.length === right.length && left.every((byte, index) => byte === right[index]);
  }
  return Object.is(left, right);
}

function retainConstants(constants: Map<string, unknown>, row: Record<string, unknown>) {
  for (const [name, value] of constants) {
    if (!sameValue(value, row[name])) {
      constants.delete(name);
    }
  }
}

/** Hudi can place different values (such as null and '') in the same directory. Verify the actual columns. */
export async function readPartition(file: RangeFile, path: string, keys: Field[], signal?: AbortSignal) {
  if (!keys.length) {
    return {};
  }
  const names = keys.map((field) => field.name);
  let constants: Map<string, unknown> | undefined;
  try {
    for await (const row of streamParquet(file, {
      columns: names,
      rowGroupConcurrency: 1,
      ...(signal && { signal }),
    })) {
      signal?.throwIfAborted();
      if (!constants) {
        constants = new Map(names.filter((name) => row[name] !== undefined).map((name) => [name, row[name]]));
      } else {
        retainConstants(constants, row);
      }
      if (!constants.size) {
        break;
      }
    }
  } catch (cause) {
    signal?.throwIfAborted();
    if (cause instanceof XTableError) {
      throw cause;
    }
    throw new XTableError('UNREADABLE_FILE', 'Cannot read Hudi partition columns in ' + path, { cause });
  }
  return Object.fromEntries(constants ?? []);
}

export function partitionLayout(
  table: HudiTable,
  keys: Field[],
  files: { partition: Record<string, unknown> }[],
  existing: boolean,
) {
  const fields = keys.filter(({ name }) => files.every((file) => Object.hasOwn(file.partition, name)));
  if (fields.length !== keys.length) {
    if (existing) {
      throw new XTableError(
        'UNSUPPORTED_FEATURE',
        'A Hudi file spans values of an existing identity partition. Choose a fresh Iceberg target.',
      );
    }
    for (const file of files) {
      file.partition = Object.fromEntries(fields.map(({ name }) => [name, file.partition[name]]));
    }
  }
  const partitionSpec: PartitionSpec = {
    'spec-id': 0,
    fields: fields.map(({ id, name }, index) => ({
      'field-id': 1000 + index,
      'source-id': id,
      name,
      transform: 'identity',
    })),
  };
  const names = fields.map(({ name }) => name);
  const skipped = table.partitionBy.filter((key) => !names.includes(key));
  const warnings = skipped.length
    ? [`The mirror keeps these Hudi partition columns as data columns only: ${skipped.join(', ')}`]
    : [];
  return { partitionSpec, partitionBy: names, warnings };
}
