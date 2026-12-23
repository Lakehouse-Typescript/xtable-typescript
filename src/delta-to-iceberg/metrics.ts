import type { AddFile } from 'delta-typescript';
import type { Field } from 'iceberg-typescript/metadata';
import type { DataFileDescriptor } from 'iceberg-typescript/table';
import { encodeBound } from '../bounds.js';
import type { StatisticText } from '../bounds.js';
import { JsonNumber, isRecord, parseExactJson } from '../json.js';
import { formatTimestampMicros, parseLong } from '../values.js';

type Metrics = Pick<DataFileDescriptor, 'valueCounts' | 'nullCounts' | 'lowerBounds' | 'upperBounds'>;

/** Values of the statistics columns, nested in the same way as the struct fields. */
type StatisticTree = Readonly<Record<string, unknown>>;

/** Turns the statistics of a Delta file into Iceberg column metrics. */
export function fileMetrics(
  file: Pick<AddFile, 'stats'>,
  rows: bigint,
  fields: readonly Field[],
  names: ReadonlyMap<number, string>,
  floatIds: ReadonlySet<number>,
): Metrics {
  const stats = parseStatistics(file.stats);
  // Statistics of another row count describe a different file.
  if (!stats || (stats['numRecords'] !== undefined && countOf(stats['numRecords']) !== rows)) {
    return {};
  }
  const valueCounts = new Map<number, bigint>();
  const nullCounts = new Map<number, bigint>();
  const lowerBounds = new Map<number, Uint8Array>();
  const upperBounds = new Map<number, Uint8Array>();
  const visit = (
    level: readonly Field[],
    nulls: StatisticTree,
    min: StatisticTree,
    max: StatisticTree,
  ): void => {
    for (const { id, name: logicalName, type } of level) {
      const name = names.get(id) ?? logicalName;
      if (typeof type === 'object') {
        if (type.type === 'struct') {
          visit(type.fields, treeOf(nulls[name]), treeOf(min[name]), treeOf(max[name]));
        }
        continue;
      }
      const nullCount = countOf(nulls[name]);
      if (nullCount !== undefined && nullCount >= 0n && nullCount <= rows) {
        nullCounts.set(id, nullCount);
        valueCounts.set(id, rows);
      }
      const lower = boundOf(type, min[name], 'lower', floatIds.has(id));
      const upper = boundOf(type, max[name], 'upper', floatIds.has(id));
      if (lower) {
        lowerBounds.set(id, lower);
      }
      if (upper) {
        upperBounds.set(id, upper);
      }
    }
  };
  visit(fields, treeOf(stats['nullCount']), treeOf(stats['minValues']), treeOf(stats['maxValues']));
  return {
    ...(valueCounts.size > 0 && { valueCounts, nullCounts }),
    ...(lowerBounds.size > 0 && { lowerBounds }),
    ...(upperBounds.size > 0 && { upperBounds }),
  };
}

function parseStatistics(text: string | undefined): StatisticTree | undefined {
  if (text === undefined || text === '') {
    return;
  }
  try {
    const stats = parseExactJson(text);
    return isRecord(stats) ? stats : undefined;
  } catch {
    // Statistics are optional, and readers skip the ones they cannot parse.
    return;
  }
}

function treeOf(value: unknown): StatisticTree {
  return isRecord(value) ? value : {};
}

function countOf(value: unknown): bigint | undefined {
  return value instanceof JsonNumber ? parseLong(value.text) : undefined;
}

function boundOf(
  type: string,
  value: unknown,
  side: 'lower' | 'upper',
  storedAsFloat: boolean,
): Uint8Array | undefined {
  const text = statisticText(type, value);
  return text && encodeBound(type, text, side, storedAsFloat);
}

function statisticText(type: string, value: unknown): StatisticText | undefined {
  if (value instanceof JsonNumber) {
    // Some writers store timestamps as a number of microseconds.
    const micros = type.startsWith('timestamp') ? parseLong(value.text) : undefined;
    return micros === undefined
      ? { text: value.text, isNumber: true }
      : { text: `${formatTimestampMicros(micros)}Z`, isNumber: false };
  }
  return typeof value === 'string' ? { text: value, isNumber: false } : undefined;
}
