import type { AddFile } from 'delta-typescript';
import type { Field } from 'iceberg-typescript/metadata';
import type { DataFileDescriptor } from 'iceberg-typescript/table';
import { encodeBound } from '../bounds.js';
import type { StatisticText } from '../bounds.js';
import { JsonNumber, isRecord, parseExactJson } from '../json.js';
import { formatTimestampMicros, parseDecimal, parseLong } from '../values.js';
import type { SchemaPlan } from './schema.js';

type Metrics = Pick<DataFileDescriptor, 'valueCounts' | 'nullCounts' | 'lowerBounds' | 'upperBounds'>;

/** Values of the statistics columns, nested in the same way as the struct fields. */
type StatisticTree = Readonly<Record<string, unknown>>;

export function statisticFields(schema: SchemaPlan) {
  const partitionIds = new Set(schema.partitionFields.map(({ id }) => id));
  return schema.fields.filter(({ id }) => !partitionIds.has(id));
}

/** Compare the same typed bounds used for file pruning, independent of JSON spelling or map order. */
export function metricsKey(rows: bigint | undefined, metrics: Metrics): string {
  function entries(values: ReadonlyMap<number, bigint | Uint8Array> | null | undefined) {
    return Array.from(values ?? [])
      .sort(([a], [b]) => a - b)
      .map(([id, value]) => [
        id,
        typeof value === 'bigint' ? String(value) : Buffer.from(value).toString('hex'),
      ]);
  }
  return JSON.stringify([
    rows?.toString(),
    entries(metrics.valueCounts),
    entries(metrics.nullCounts),
    entries(metrics.lowerBounds),
    entries(metrics.upperBounds),
  ]);
}

export function sourceMetricsKey(schema: SchemaPlan) {
  const fields = statisticFields(schema);
  const floatIds = new Set<number>();
  return (file: AddFile) => {
    const stats = statistics(file);
    const rows = countOf(stats?.numRecords);
    return metricsKey(rows, columnMetrics(stats, rows, fields, schema.storageNames, floatIds));
  };
}

/** Turns the statistics of a Delta file into Iceberg column metrics. */
export function fileMetrics(
  file: AddFile,
  rows: bigint,
  fields: readonly Field[],
  names: ReadonlyMap<number, string>,
  floatIds: ReadonlySet<number>,
): Metrics {
  return columnMetrics(statistics(file), rows, fields, names, floatIds);
}

function columnMetrics(
  stats: StatisticTree | undefined,
  rows: bigint | undefined,
  fields: readonly Field[],
  names: ReadonlyMap<number, string>,
  floatIds: ReadonlySet<number>,
): Metrics {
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
      if (nullCount !== undefined && nullCount >= 0n && (rows === undefined || nullCount <= rows)) {
        nullCounts.set(id, nullCount);
        if (rows !== undefined) {
          valueCounts.set(id, rows);
        }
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
    ...(valueCounts.size > 0 && { valueCounts }),
    ...(nullCounts.size > 0 && { nullCounts }),
    ...(lowerBounds.size > 0 && { lowerBounds }),
    ...(upperBounds.size > 0 && { upperBounds }),
  };
}

function statistics(file: AddFile): StatisticTree | undefined {
  if (file.stats) {
    try {
      const stats = parseExactJson(file.stats);
      if (isRecord(stats)) {
        return stats;
      }
    } catch {
      // Checkpoints can also store typed statistics in stats_parsed.
    }
  }
  return file.stats_parsed ?? undefined;
}

function treeOf(value: unknown): StatisticTree {
  return isRecord(value) ? value : {};
}

function countOf(value: unknown): bigint | undefined {
  if (typeof value === 'bigint') {
    return value;
  }
  if (typeof value === 'number' && Number.isSafeInteger(value)) {
    return BigInt(value);
  }
  if (value instanceof JsonNumber) {
    return parseLong(value.text) ?? parseDecimal(value.text, { precision: 19, scale: 0 });
  }
  return undefined;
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
  if (value instanceof JsonNumber || typeof value === 'bigint' || typeof value === 'number') {
    const text = value instanceof JsonNumber ? value.text : String(value);
    if (type.startsWith('timestamp')) {
      const micros = countOf(value);
      return micros === undefined
        ? undefined
        : { text: `${formatTimestampMicros(micros)}Z`, isNumber: false };
    }
    if (type === 'int' || type === 'long') {
      const integer = countOf(value);
      return integer === undefined ? undefined : { text: String(integer), isNumber: true };
    }
    return { text, isNumber: true };
  }
  return typeof value === 'string' ? { text: value, isNumber: false } : undefined;
}
