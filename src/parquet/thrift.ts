import { XTableError } from '../errors.js';

const enum Wire {
  Stop = 0,
  True = 1,
  False = 2,
  Byte = 3,
  I16 = 4,
  I32 = 5,
  I64 = 6,
  Double = 7,
  Binary = 8,
  List = 9,
  Set = 10,
  Map = 11,
  Struct = 12,
  Uuid = 13,
}

/** Reads the parts of the Thrift compact protocol that Parquet footers use. */
export class ThriftReader {
  #offset = 0;
  readonly #view: DataView;

  constructor(readonly bytes: Uint8Array) {
    this.#view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  /**
   * Calls `visit` once for each field of a struct. The visitor returns false for a field that it
   * did not read, and the reader skips that value. It returns 'stop' to end the struct early.
   */
  struct(visit: (id: number, type: number) => boolean | 'stop'): void {
    let id = 0;
    for (;;) {
      const header = this.#byte();
      const type = header & 0x0f;
      if (type === Wire.Stop) {
        return;
      }
      const delta = header >>> 4;
      id = delta === 0 ? this.integer() : id + delta;
      const handled = visit(id, type);
      if (handled === 'stop') {
        return;
      }
      if (!handled) {
        this.#skip(type, 0);
      }
    }
  }

  list(visit: (index: number) => void): void {
    const { size } = this.#listHeader();
    for (let index = 0; index < size; index++) {
      visit(index);
    }
  }

  integer(): number {
    return Number(this.long());
  }

  long(): bigint {
    const value = this.#varint();
    return (value >> 1n) ^ -(value & 1n);
  }

  byte(): number {
    return (this.#byte() << 24) >> 24;
  }

  text(): string {
    const length = Number(this.#varint());
    const end = this.#offset + length;
    if (end > this.bytes.length) {
      throw invalid();
    }
    const text = Buffer.from(this.bytes.buffer, this.bytes.byteOffset + this.#offset, length).toString(
      'utf8',
    );
    this.#offset = end;
    return text;
  }

  #byte(): number {
    if (this.#offset >= this.bytes.length) {
      throw invalid();
    }
    return this.#view.getUint8(this.#offset++);
  }

  #varint(): bigint {
    let low = 0;
    let shift = 0;
    // Most values fit into four bytes, where plain numbers are exact and faster.
    while (shift < 28) {
      const byte = this.#byte();
      low += (byte & 0x7f) * 2 ** shift;
      shift += 7;
      if (byte < 0x80) {
        return BigInt(low);
      }
    }
    let value = BigInt(low);
    for (; shift < 70; shift += 7) {
      const byte = this.#byte();
      value |= BigInt(byte & 0x7f) << BigInt(shift);
      if (byte < 0x80) {
        return value;
      }
    }
    throw invalid();
  }

  #listHeader(): { size: number; type: number } {
    const header = this.#byte();
    const short = header >>> 4;
    const size = short === 15 ? Number(this.#varint()) : short;
    if (size > this.bytes.length) {
      throw invalid();
    }
    return { size, type: header & 0x0f };
  }

  #skip(type: number, depth: number, inCollection = false): void {
    if (depth > 64) {
      throw invalid();
    }
    switch (type) {
      case Wire.True:
      case Wire.False:
        if (inCollection) {
          this.#byte();
        }
        return;
      case Wire.Byte:
        this.#byte();
        return;
      case Wire.I16:
      case Wire.I32:
      case Wire.I64:
        this.#varint();
        return;
      case Wire.Double:
        this.#advance(8);
        return;
      case Wire.Uuid:
        this.#advance(16);
        return;
      case Wire.Binary:
        this.#advance(Number(this.#varint()));
        return;
      case Wire.List:
      case Wire.Set: {
        const { size, type: element } = this.#listHeader();
        for (let index = 0; index < size; index++) {
          this.#skip(element, depth + 1, true);
        }
        return;
      }
      case Wire.Map:
        this.#skipMap(depth);
        return;
      case Wire.Struct:
        this.struct((_id, field) => {
          this.#skip(field, depth + 1);
          return true;
        });
        return;
      default:
        throw invalid();
    }
  }

  #skipMap(depth: number): void {
    const size = Number(this.#varint());
    if (size === 0) {
      return;
    }
    const types = this.#byte();
    for (let index = 0; index < size; index++) {
      this.#skip(types >>> 4, depth + 1, true);
      this.#skip(types & 0x0f, depth + 1, true);
    }
  }

  #advance(length: number): void {
    this.#offset += length;
    if (this.#offset > this.bytes.length) {
      throw invalid();
    }
  }
}

function invalid(): XTableError {
  return new XTableError('CORRUPT_DATA', 'Invalid Parquet footer');
}
