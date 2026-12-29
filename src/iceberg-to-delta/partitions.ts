import type { DeltaTable } from 'delta-typescript';
import { specsFor } from 'iceberg-typescript/metadata';
import type { FileScanTask, IcebergTable } from 'iceberg-typescript/table';
import type { IcebergField } from '../iceberg-schema.js';
import { formatDateDays } from '../values.js';

/** Types whose partition text every Delta reader parses to the same value. */
const partitionTypes = /^(?:boolean|int|long|date|string|decimal\(.*\))$/;

/** Reads the values of identity partition fields, by the ID of their source column. */
export type PartitionReader = (task: Pick<FileScanTask, 'specId' | 'file'>) => ReadonlyMap<number, unknown>;

export function partitionReader({ metadata }: IcebergTable): PartitionReader {
  const specs = new Map(
    specsFor(metadata).map((spec) => [
      spec['spec-id'],
      spec.fields.flatMap(({ 'source-id': id, name, transform }) =>
        transform === 'identity' && id !== undefined ? [{ id, name }] : [],
      ),
    ]),
  );
  return ({ specId, file }) =>
    new Map((specs.get(specId) ?? []).map(({ id, name }) => [id, file.partition[name] ?? null]));
}

/**
 * Chooses the columns that can partition the Delta table: identity partition columns that every
 * live file has a value for. Other partition transforms still prune through file statistics.
 */
export function choosePartitionColumns(
  table: IcebergTable,
  tasks: readonly FileScanTask[],
  valuesOf: PartitionReader,
): readonly IcebergField[] {
  const values = tasks.map(valuesOf);
  const columns = table.spec().fields.flatMap(({ 'source-id': id, transform }) => {
    const field = table.schema.fields.find((candidate) => candidate.id === id);
    const isUsable =
      field !== undefined &&
      transform === 'identity' &&
      typeof field.type === 'string' &&
      partitionTypes.test(field.type) &&
      values.every((file) => {
        const value = file.get(field.id);
        // Empty strings look like null in Delta. Expanded years need a
        // physical date column because readers disagree on their text.
        return (
          file.has(field.id) &&
          value !== '' &&
          (field.type !== 'date' || value === null || isPortableDate(value))
        );
      });
    return isUsable ? [field] : [];
  });
  return columns.length < table.schema.fields.length ? columns : [];
}

// Day counts for 0001-01-01 through 9999-12-31, inclusive.
function isPortableDate(value: unknown): boolean {
  return typeof value === 'number' && value >= -719_162 && value <= 2_932_896;
}

/** Check earlier mirrors for date partitions outside years 0001 through 9999. */
export function hasExpandedDates(delta: DeltaTable): boolean {
  if (delta.metadata.partitionColumns.length === 0) {
    return false;
  }
  const names = delta.schema.fields
    .filter(({ name, type }) => type === 'date' && delta.metadata.partitionColumns.includes(name))
    .map(({ name, metadata }) => String(metadata['delta.columnMapping.physicalName'] ?? name));
  return (
    names.length > 0 &&
    delta.files().some(({ partitionValues }) =>
      names.some((key) => {
        const value = partitionValues[key];
        return value != null && !/^(?!0000)\d{4}-/.test(value);
      }),
    )
  );
}

export function samePartitions(delta: DeltaTable, columns: readonly IcebergField[]): boolean {
  const { partitionColumns } = delta.metadata;
  return (
    partitionColumns.length === columns.length &&
    columns.every(({ name }, index) => name === partitionColumns[index])
  );
}

/** Text of a partition value in the Delta log. */
export function partitionText({ type }: IcebergField, value: unknown): string | null {
  if (value === null || value === undefined) {
    return null;
  }
  return type === 'date' && typeof value === 'number' ? formatDateDays(value) : String(value);
}
