import type { AddFile } from 'delta-typescript';
import { parseIcebergJson } from 'iceberg-typescript';
import type { Field } from 'iceberg-typescript/metadata';
import type { DataFileDescriptor } from 'iceberg-typescript/table';
import { encodeBound, encodeIntegerBound, invertedBounds } from '../bounds.js';
import type { StatisticText } from '../bounds.js';
import { JsonNumber, isRecord, parseExactJson } from '../json.js';
import { formatTimestampMicros, parseDateDays, parseDecimal, parseLong } from '../values.js';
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
    const pairs: [number, string][] = [];
    let ordered = true;
    let previous = -1;
    for (const [id, value] of values ?? []) {
      if (id < previous) {
        ordered = false;
      }
      previous = id;
      const encoded =
        typeof value === 'bigint'
          ? String(value)
          : (Buffer.isBuffer(value)
              ? value
              : Buffer.from(value.buffer, value.byteOffset, value.byteLength)
            ).toString('hex');
      pairs.push([id, encoded]);
    }
    return ordered ? pairs : pairs.sort(([a], [b]) => a - b);
  }
  return JSON.stringify([
    rows?.toString(),
    entries(metrics.valueCounts),
    entries(metrics.nullCounts),
    entries(metrics.lowerBounds),
    entries(metrics.upperBounds),
  ]);
}

export type FingerprintMode = 'fingerprint' | 'legacy-fingerprint' | 'checkpoint-fingerprint';
type Purpose = 'pruning' | FingerprintMode;

export function sourceMetricsKey(schema: SchemaPlan, purpose: Purpose = 'pruning') {
  const fields = statisticFields(schema);
  const floatIds = new Set<number>();
  return (file: AddFile) => {
    const stats = statistics(file);
    const rows = countOf(stats?.numRecords);
    return metricsKey(rows, columnMetrics(stats, rows, fields, schema.storageNames, floatIds, purpose));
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
  return columnMetrics(statistics(file), rows, fields, names, floatIds, 'pruning');
}

function columnMetrics(
  stats: StatisticTree | undefined,
  rows: bigint | undefined,
  fields: readonly Field[],
  names: ReadonlyMap<number, string>,
  floatIds: ReadonlySet<number>,
  purpose: Purpose,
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
      const lower = boundOf(type, min[name], 'lower', floatIds.has(id), purpose);
      const upper = boundOf(type, max[name], 'upper', floatIds.has(id), purpose);
      const validCount =
        nullCount !== undefined && nullCount >= 0n && (rows === undefined || nullCount <= rows);
      // Preserve the v1 source fingerprint even for contradictory bounds.
      // Only the metrics published for pruning should discard those columns.
      if (
        purpose === 'pruning' &&
        ((lower && upper && invertedBounds(type, lower, upper)) ||
          (nullCount !== undefined &&
            (!validCount || (nullCount === rows && (min[name] != null || max[name] != null)))))
      ) {
        continue;
      }
      if (validCount) {
        nullCounts.set(id, nullCount);
        if (rows !== undefined) {
          valueCounts.set(id, rows);
        }
      }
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
      // Preserve source spelling for decimals and exponents. Integer-only logs
      // can use the lossless integer reader without a reviver on every value.
      const stats = /\d[.eE]/.test(file.stats) ? parseExactJson(file.stats) : parseIcebergJson(file.stats);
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
  purpose: Purpose,
): Buffer | undefined {
  if ((type === 'int' || type === 'long') && typeof value !== 'string') {
    const integer = countOf(value);
    return integer === undefined ? undefined : encodeIntegerBound(type, integer);
  }
  const legacy = purpose === 'legacy-fingerprint' || purpose === 'checkpoint-fingerprint';
  const timestamp = type === 'timestamp' || type === 'timestamptz';
  if (timestamp && typeof value !== 'string') {
    const micros = countOf(value);
    if (micros === undefined || BigInt.asIntN(64, micros) !== micros) {
      return;
    }
    if (legacy && !legacyDate(formatTimestampMicros(micros))) {
      return;
    }
    // A typed checkpoint stores .123 and .123000 as the same integer.
    const rounded = purpose === 'pruning' || purpose === 'checkpoint-fingerprint';
    const slack = rounded && side === 'upper' && micros % 1000n === 0n ? 999n : 0n;
    return encodeIntegerBound('long', micros + slack);
  }
  const text = statisticText(value);
  if (!text || (legacy && (timestamp || type === 'date') && !legacyDate(text.text))) {
    return;
  }
  // Fingerprint the recorded instant independently of pruning slack.
  const bound = timestamp && purpose === 'fingerprint' ? 'lower' : side;
  return encodeBound(type, text, bound, storedAsFloat);
}

// Older mirrors skipped calendar bounds beyond the JavaScript Date range.
function legacyDate(text: string): boolean {
  const days = parseDateDays(text.split(/[T ]/, 1)[0] ?? '');
  return days !== undefined && Math.abs(days) <= 100_000_000;
}

function statisticText(value: unknown): StatisticText | undefined {
  if (value instanceof JsonNumber || typeof value === 'bigint' || typeof value === 'number') {
    return { text: value instanceof JsonNumber ? value.text : String(value), isNumber: true };
  }
  return typeof value === 'string' ? { text: value, isNumber: false } : undefined;
}
