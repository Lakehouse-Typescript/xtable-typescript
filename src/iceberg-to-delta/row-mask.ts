import type { FileScanTask } from 'iceberg-typescript/table';
import { XTableError } from '../errors.js';

/** A bit per physical row. A scan marks survivors, a dense position delete file marks deletions. */
export class RowMask {
  readonly #bits: Uint8Array;
  readonly count: number;

  constructor({ recordCount, path }: FileScanTask['file']) {
    this.count = Number(recordCount);
    if (!Number.isSafeInteger(this.count) || this.count < 0) {
      throw new XTableError('CORRUPT_DATA', `Invalid record count for ${path}: ${recordCount}`);
    }
    this.#bits = new Uint8Array(Math.ceil(this.count / 8));
  }

  /** Returns false if the caller has already marked this position. */
  mark(position: number): boolean {
    // The byte index can exceed the range of a 32-bit shift.
    const index = Math.floor(position / 8);
    const previous = this.#bits[index] ?? 0;
    const mask = 1 << (position % 8);
    this.#bits[index] = previous | mask;
    return (previous & mask) === 0;
  }

  *positions(which: 'marked' | 'unmarked'): Generator<bigint, void, unknown> {
    const invert = which === 'marked' ? 0 : 0xff;
    for (let index = 0; index < this.#bits.length; index++) {
      const byte = (this.#bits[index] ?? 0) ^ invert;
      if (byte === 0) {
        continue;
      }
      const start = index * 8;
      for (let bit = 0; bit < 8 && start + bit < this.count; bit++) {
        if (byte & (1 << bit)) {
          yield BigInt(start + bit);
        }
      }
    }
  }
}
