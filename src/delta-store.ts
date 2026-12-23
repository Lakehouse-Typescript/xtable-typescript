import { open, stat } from 'node:fs/promises';
import { join, sep } from 'node:path';
import { pathToFileURL } from 'node:url';
import { FileStorage, getDeltaErrorCode, openTable } from 'delta-typescript';
import type { AddFile, DeltaStorage, DeltaTable } from 'delta-typescript';
import { XTableError, defined } from './errors.js';
import {
  decodeDeltaPath,
  encodeDeltaPath,
  externalLocation,
  hasScheme,
  joinLocation,
  localDirectory,
  localLocation,
  localPaths,
  pathWithin,
  storageKey,
} from './locations.js';
import type { RangeReader } from './parquet/footer.js';
import type { DeltaLocation } from './types.js';

type DeletionVector = NonNullable<AddFile['deletionVector']>;

/** A Delta table with the means to read its files and to name them for Iceberg. */
export class DeltaStore {
  constructor(
    readonly storage: DeltaStorage,
    /** Local root directory, or undefined for object storage. */
    readonly directory: string | undefined,
    readonly location: string,
    /** Skips the path checks of the local adapter, which cost more than the read of a footer. */
    readonly isPlainDirectory = false,
  ) {}

  async open(): Promise<DeltaTable> {
    const table = await this.openIfPresent();
    if (!table) {
      throw new XTableError('TABLE_NOT_FOUND', `No Delta table at ${this.location}`);
    }
    return table;
  }

  async openIfPresent(): Promise<DeltaTable | undefined> {
    try {
      return await openTable(this.storage);
    } catch (error) {
      if (getDeltaErrorCode(error) === 'VERSION_ERROR') {
        return;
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

  /**
   * Path of an Iceberg file in the Delta log: relative inside of the table folder, a URI outside.
   * Writers disagree on percent escapes in `file:///` locations, so `size` tells which file it is.
   */
  async logPath(location: string, size: bigint): Promise<string> {
    if (this.directory === undefined) {
      const root = storageKey(this.location);
      const key = storageKey(location);
      return key.startsWith(`${root}/`) ? encodeDeltaPath(key.slice(root.length + 1)) : location;
    }
    const candidates = localPaths(location);
    if (candidates.length === 0) {
      return location;
    }
    const sizes = candidates.length > 1 ? await Promise.all(candidates.map(fileSize)) : [];
    const path = defined(candidates[Math.max(sizes.indexOf(size), 0)], 'local path');
    const inner = pathWithin(this.directory, path);
    return inner === undefined ? pathToFileURL(path).href : encodeDeltaPath(inner.replaceAll(sep, '/'));
  }

  fileReader(path: string, signal?: AbortSignal): RangeReader {
    const external = hasScheme(path) || path.startsWith('/');
    const key = external && !hasScheme(path) ? decodeDeltaPath(path) : path;
    return (offset, length) =>
      this.#read(external ? key : decodeDeltaPath(path), external, offset, length, signal);
  }

  /** Publishes a new file. Fails with a conflict when another writer already created it. */
  async create(key: string, contents: Uint8Array): Promise<void> {
    if (!this.storage.create) {
      throw new XTableError('INVALID_ARGUMENT', `The storage adapter of ${this.location} is read-only`);
    }
    if (!(await this.storage.create(key, contents))) {
      throw new XTableError('COMMIT_CONFLICT', `${this.location} changed during the sync`);
    }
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
      if (external) {
        bytes = await this.storage.readExternal?.(key, range, signal);
      } else if (this.isPlainDirectory && this.directory !== undefined && !key.split('/').includes('..')) {
        bytes = await readLocal(join(this.directory, key), offset, length);
      } else {
        bytes = await this.storage.read(key, range, signal);
      }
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

async function readLocal(path: string, offset: number, length: number): Promise<Uint8Array> {
  const file = await open(path);
  try {
    const { buffer, bytesRead } = await file.read(Buffer.allocUnsafe(length), 0, length, offset);
    return buffer.subarray(0, bytesRead);
  } finally {
    await file.close();
  }
}

async function fileSize(path: string): Promise<bigint | undefined> {
  const info = await stat(path, { bigint: true }).catch(() => undefined);
  return info?.size;
}

export function deltaStore(table: DeltaLocation): DeltaStore {
  if (typeof table === 'string' || table instanceof URL) {
    const directory = localDirectory(table);
    return new DeltaStore(
      new FileStorage(directory, { allowExternalFiles: true }),
      directory,
      localLocation(directory),
      true,
    );
  }
  const { storage, location } = table;
  if (storage instanceof FileStorage) {
    return new DeltaStore(storage, localDirectory(storage.root), localLocation(storage.root));
  }
  if (!/^[a-z][a-z\d+.-]*:\/\/[^/]/i.test(location)) {
    throw new XTableError('INVALID_ARGUMENT', `Expected an absolute table URI, received ${location}`);
  }
  return new DeltaStore(storage, undefined, location.replace(/\/+$/, ''));
}
