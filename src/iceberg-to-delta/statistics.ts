import type { IcebergField } from '../iceberg-schema.js';
import type { FileScanTask } from 'iceberg-typescript/table';
import { decodeBound, invertedBounds } from '../bounds.js';
import { rawNumber } from '../json.js';

type DataFile = FileScanTask['file'];
type StatisticTree = Record<string, unknown>;

// JSON has an exact representation for every integer, including unsigned counts.
function jsonValue(value: unknown) {
  if (typeof value !== 'bigint') {
    return value;
  }
  const n = Number(value);
  return Number.isSafeInteger(n) ? n : rawNumber(String(value));
}

function invalidCounts(rows: bigint, nulls = 0n, nans = 0n, hasBounds: boolean): boolean {
  const absent = nulls + nans;
  return nulls < 0n || nans < 0n || absent > rows || (absent === rows && hasBounds);
}

/** Turns the column metrics of an Iceberg data file into Delta statistics. */
export function fileStatistics(
  file: DataFile,
  fields: readonly IcebergField[],
  names: ReadonlyMap<number, string>,
  hasDeletedRows: boolean,
): string {
  const { recordCount, lowerBounds, upperBounds, nullCounts, nanCounts } = file;
  function addColumn(
    id: number,
    key: string,
    type: IcebergField['type'],
    minValues: StatisticTree,
    maxValues: StatisticTree,
    nullCount: StatisticTree,
  ) {
    const nulls = nullCounts?.get(id);
    const floating = type === 'float' || type === 'double';
    const nans = floating ? nanCounts?.get(id) : 0n;

    const lower = lowerBounds?.get(id);
    const upper = upperBounds?.get(id);
    if (invalidCounts(recordCount, nulls, nans, Boolean(lower || upper))) {
      return;
    }
    if (typeof type === 'string') {
      const min = lower && decodeBound(type, lower, 'lower');
      const max = upper && decodeBound(type, upper, 'upper');
      if (lower && upper && min !== undefined && max !== undefined && invertedBounds(type, lower, upper)) {
        return;
      }
      if (min !== undefined) {
        minValues[key] = jsonValue(min);
      }
      // Delta sorts NaNs last. Iceberg excludes them from its upper bound.
      if (max !== undefined && nans === 0n) {
        maxValues[key] = jsonValue(max);
      }
    }
    if (nulls !== undefined) {
      nullCount[key] = jsonValue(nulls);
    }
  }

  // Check all three metrics together so invalid counts cannot hide matching
  // rows. Keep usable siblings and their physical names, including __proto__.
  function collect(level: readonly IcebergField[]) {
    const minValues: StatisticTree = Object.create(null);
    const maxValues: StatisticTree = Object.create(null);
    const nullCount: StatisticTree = Object.create(null);
    for (const { id, name, type } of level) {
      const key = names.get(id) ?? name;
      if (typeof type === 'object' && type.type === 'struct') {
        const nested = collect(type.fields);
        if (Object.keys(nested.minValues).length) {
          minValues[key] = nested.minValues;
        }
        if (Object.keys(nested.maxValues).length) {
          maxValues[key] = nested.maxValues;
        }
        if (Object.keys(nested.nullCount).length) {
          nullCount[key] = nested.nullCount;
        }
        continue;
      }
      addColumn(id, key, type, minValues, maxValues, nullCount);
    }
    return { minValues, maxValues, nullCount };
  }
  return JSON.stringify({
    numRecords: jsonValue(recordCount),
    ...collect(fields),
    ...(hasDeletedRows && { tightBounds: false }),
  });
}
