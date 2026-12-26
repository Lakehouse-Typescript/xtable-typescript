import { XTableError } from './errors.js';

/** Table property that marks a table as a copy and names the format of its original. */
export const sourceFormatProperty = 'xtable.source.format';

/** Refuses to copy a table that is a copy itself. */
export function assertOriginal(settings: Readonly<Record<string, string>>, name: string): void {
  const format = settings[sourceFormatProperty];
  if (format !== undefined) {
    const original =
      new Map([
        ['ICEBERG', 'an Iceberg'],
        ['HUDI', 'a Hudi'],
        ['DELTA', 'a Delta'],
      ]).get(format) ?? 'a source';
    throw new XTableError(
      'INVALID_ARGUMENT',
      `${name} is a copy of ${original} table. Sync from the original`,
    );
  }
}
