import { crc32 } from 'node:zlib';
import { XTableError } from './errors.js';

const z85Alphabet =
  '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#';

export function decodeZ85(text: string): Uint8Array {
  const decoded = Buffer.alloc((text.length / 5) * 4);
  for (let offset = 0; offset < text.length; offset += 5) {
    let value = 0;
    for (const character of text.slice(offset, offset + 5).padEnd(5, ' ')) {
      const digit = z85Alphabet.indexOf(character);
      if (digit === -1) {
        throw new XTableError('CORRUPT_DATA', 'Invalid Z85 text in a Delta deletion vector');
      }
      value = value * 85 + digit;
    }
    if (value > 0xffff_ffff) {
      throw new XTableError('CORRUPT_DATA', 'Invalid Z85 text in a Delta deletion vector');
    }
    decoded.writeUInt32BE(value, (offset / 5) * 4);
  }
  return decoded;
}

/** Encodes bytes whose length is a multiple of four. */
function encodeZ85(bytes: Uint8Array): string {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let text = '';
  for (let offset = 0; offset < bytes.length; offset += 4) {
    let value = view.getUint32(offset);
    let group = '';
    for (let index = 0; index < 5; index++) {
      group = z85Alphabet.charAt(value % 85) + group;
      value = Math.floor(value / 85);
    }
    text += group;
  }
  return text;
}

const bitmapMagic = 1_681_511_377;

/**
 * Wraps a serialized roaring bitmap in the frame that Delta deletion vector files and Iceberg
 * `deletion-vector-v1` blobs share: big-endian length, magic with bitmap, big-endian CRC-32.
 */
export function frameBitmap(bitmap: Uint8Array): Uint8Array {
  const frame = Buffer.alloc(bitmap.length + 8);
  frame.writeUInt32BE(bitmap.length, 0);
  frame.set(bitmap, 4);
  frame.writeUInt32BE(crc32(bitmap), 4 + bitmap.length);
  return frame;
}

/** Checks the frame around a serialized bitmap and returns the bytes with magic and bitmap. */
export function unframeBitmap(frame: Uint8Array, source: string): Uint8Array {
  const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
  if (frame.length < 12 || view.getUint32(0) !== frame.length - 8) {
    throw new XTableError('CORRUPT_DATA', `Invalid deletion vector length in ${source}`);
  }
  const bitmap = frame.subarray(4, frame.length - 4);
  if (view.getUint32(frame.length - 4) !== crc32(bitmap)) {
    throw new XTableError('CORRUPT_DATA', `Deletion vector checksum does not match in ${source}`);
  }
  checkBitmapMagic(bitmap, source);
  return bitmap;
}

export function checkBitmapMagic(bitmap: Uint8Array, source: string): void {
  const magic = new DataView(bitmap.buffer, bitmap.byteOffset, bitmap.byteLength).getUint32(0, true);
  if (magic !== bitmapMagic) {
    throw new XTableError('UNSUPPORTED_FEATURE', `Unsupported deletion vector format in ${source}`);
  }
}

const encodedUuidLength = 20;

/** Expands a relative deletion vector reference: an optional folder, then a Z85 encoded UUID. */
export function vectorPath(reference: string): string {
  const prefix = reference.slice(0, -encodedUuidLength);
  const hex = Buffer.from(decodeZ85(reference.slice(-encodedUuidLength))).toString('hex');
  const uuid = hex.replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, '$1-$2-$3-$4-$5');
  return `${prefix === '' ? '' : `${prefix}/`}deletion_vector_${uuid}.bin`;
}

/** Shortens the folder and the UUID of a deletion vector file to the reference in the Delta log. */
export function vectorReference(folder: string, uuid: string): string {
  return folder + encodeZ85(Buffer.from(uuid.replaceAll('-', ''), 'hex'));
}
