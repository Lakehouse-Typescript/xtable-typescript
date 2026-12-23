import type { IcebergField } from '../iceberg-schema.js';
import type { FileScanTask } from 'iceberg-typescript/table';
import { decodeBound } from '../bounds.js';
import { stringifyJson } from '../json.js';

type DataFile = FileScanTask['file'];

/** Values by the name of a column, nested for the fields of a struct. */
type StatisticTree = Record<string, unknown>;

/** Turns the column metrics of an Iceberg data file into Delta statistics. */
export function fileStatistics(
  file: DataFile,
  fields: readonly IcebergField[],
  names: ReadonlyMap<number, string>,
  hasDeletedRows: boolean,
): string {
  const { recordCount, lowerBounds, upperBounds, nullCounts, nanCounts } = file;
  const bound = ({ id, type }: IcebergField, side: 'lower' | 'upper'): unknown => {
    const bytes = (side === 'lower' ? lowerBounds : upperBounds)?.get(id);
    // Delta readers sort NaN last, and Iceberg leaves it out of the upper bound.
    const hidesNaN = side === 'upper' && isFloating(type) && nanCounts?.get(id) !== 0n;
    return bytes && typeof type === 'string' && !hidesNaN ? decodeBound(type, bytes, side) : undefined;
  };
  const collect = (
    level: readonly IcebergField[],
    valueOf: (field: IcebergField) => unknown,
  ): StatisticTree | undefined => {
    const tree = Object.fromEntries(
      level.flatMap((field) => {
        const { id, name, type } = field;
        const isStruct = typeof type === 'object' && type.type === 'struct';
        const value = isStruct ? collect(type.fields, valueOf) : valueOf(field);
        return value === undefined ? [] : [[names.get(id) ?? name, value]];
      }),
    );
    return Object.keys(tree).length > 0 ? tree : undefined;
  };
  return stringifyJson({
    numRecords: recordCount,
    minValues: collect(fields, (field) => bound(field, 'lower')) ?? {},
    maxValues: collect(fields, (field) => bound(field, 'upper')) ?? {},
    nullCount: collect(fields, ({ id }) => nullCounts?.get(id)) ?? {},
    // The bounds still count the deleted rows.
    ...(hasDeletedRows && { tightBounds: false }),
  });
}

function isFloating(type: IcebergField['type']): boolean {
  return type === 'float' || type === 'double';
}
