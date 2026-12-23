import { FileStorage, getDeltaErrorCode, openTable } from 'delta-typescript';
import type { AddFile, DeltaStorage, DeltaTable } from 'delta-typescript';
import { XTableError } from '../errors.js';
import {
  decodeDeltaPath,
  externalLocation,
  hasScheme,
  joinLocation,
  localDirectory,
  localLocation,
} from '../locations.js';
import type { RangeReader } from '../parquet/footer.js';
import type { DeltaLocation } from '../types.js';

type DeletionVector = NonNullable<AddFile['deletionVector']>;

/** A Delta table with the means to read its files and to name them for Iceberg. */
export class DeltaSource {
  constructor(
    readonly storage: DeltaStorage,
    /** Local root directory, or undefined for object storage. */
    readonly directory: string | undefined,
    readonly location: string,
  ) {}

  async open(): Promise<DeltaTable> {
    try {
      return await openTable(this.storage);
    } catch (error) {
      if (getDeltaErrorCode(error) === 'VERSION_ERROR') {
        throw new XTableError('TABLE_NOT_FOUND', `No Delta table at ${this.location}`, { cause: error });
      }
      throw error;
    }
  }

  /** Iceberg location of a file in the Delta log. */
  fileLocation(path: string): string {
    if (hasScheme(path)) {
      return externalLocation(path);
    }
    const key = decodeDeltaPath(path);
    if (key.startsWith('/')) {
      if (this.directory === undefined) {
        throw new XTableError('UNSUPPORTED_FEATURE', `Absolute Delta data path without a scheme: ${path}`);
      }
      return localLocation(key);
    }
    return this.keyLocation(key);
  }

  keyLocation(key: string): string {
    return this.directory === undefined
      ? joinLocation(this.location, key)
      : localLocation(joinLocation(this.directory, key));
  }

  fileReader(path: string, signal?: AbortSignal): RangeReader {
    const external = hasScheme(path) || path.startsWith('/');
    const key = external && !hasScheme(path) ? decodeDeltaPath(path) : path;
    return (offset, length) =>
      this.#read(external ? key : decodeDeltaPath(path), external, offset, length, signal);
  }

  /** Reads the framed bitmap of a deletion vector file. */
  vectorReader(vector: DeletionVector, uuidPath: string, signal?: AbortSignal): RangeReader {
    const external = vector.storageType === 'p';
    const key = external ? vector.pathOrInlineDv : uuidPath;
    return (offset, length) => this.#read(key, external, offset, length, signal);
  }

  async #read(
    key: string,
    external: boolean,
    offset: number,
    length: number,
    signal: AbortSignal | undefined,
  ): Promise<Uint8Array> {
    const range = { start: offset, end: offset + length };
    if (external && !this.storage.readExternal) {
      throw new XTableError('UNSUPPORTED_FEATURE', `The storage adapter cannot read ${key}`);
    }
    let bytes: Uint8Array | undefined;
    try {
      bytes = external
        ? await this.storage.readExternal?.(key, range, signal)
        : await this.storage.read(key, range, signal);
    } catch (cause) {
      signal?.throwIfAborted();
      throw new XTableError('UNREADABLE_FILE', `Cannot read ${key}`, { cause });
    }
    if (bytes?.length !== length) {
      throw new XTableError('UNREADABLE_FILE', `The file is shorter than expected: ${key}`);
    }
    return bytes;
  }
}

export function deltaSource(source: DeltaLocation): DeltaSource {
  if (typeof source === 'string' || source instanceof URL) {
    const directory = localDirectory(source);
    return new DeltaSource(new FileStorage(directory), directory, localLocation(directory));
  }
  const { storage, location } = source;
  if (storage instanceof FileStorage) {
    return new DeltaSource(storage, localDirectory(storage.root), localLocation(storage.root));
  }
  if (!/^[a-z][a-z\d+.-]*:\/\/[^/]/i.test(location)) {
    throw new XTableError('INVALID_ARGUMENT', `Expected an absolute table URI, received ${location}`);
  }
  return new DeltaSource(storage, undefined, location.replace(/\/+$/, ''));
}
