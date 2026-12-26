import { randomUUID } from 'node:crypto';
import { link, mkdir, mkdtemp, open, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { getIcebergErrorCode } from 'iceberg-typescript';
import { createMetadata, stringifyIcebergJson } from 'iceberg-typescript/metadata';
import type { PartitionSpec, SchemaInput } from 'iceberg-typescript/metadata';
import type { Catalog, RegisterableCatalog, RestCatalog, TableIdentifier } from 'iceberg-typescript/rest';
import { localFileIO } from 'iceberg-typescript/storage';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import { IcebergTable, LocalTable } from 'iceberg-typescript/table';
import type { FileDelta, RowDeltaOptions } from 'iceberg-typescript/table';
import { XTableError } from './errors.js';
import { joinLocation, localDirectory, localLocation } from './locations.js';
import type { IcebergLocation } from './types.js';

/**
 * Folder of the Iceberg table inside of a Delta table. Delta's VACUUM leaves folders alone when their
 * name starts with an underscore.
 */
export const icebergFolder = '_iceberg';

type RestStoreCatalog = Pick<
  RestCatalog,
  'loadTable' | 'createTable' | 'registerTable' | 'dropTable' | 'transaction' | 'expireSnapshots'
>;
type SqlStoreCatalog = Pick<Catalog<LocalTable>, 'loadTable' | 'createTable' | 'dropTable'> &
  RegisterableCatalog<LocalTable>;

/** `RestCatalog`, `SQLiteCatalog` or `PostgreSQLCatalog` from `iceberg-typescript`. */
export type IcebergCatalog = RestStoreCatalog | SqlStoreCatalog;

export interface TableDefinition {
  readonly schema: SchemaInput;
  readonly partitionSpec: PartitionSpec;
  readonly formatVersion: 2 | 3;
  readonly properties: Record<string, string>;
  readonly location?: string;
}

/** Changes that one commit publishes together. */
export interface TableChange {
  readonly table: IcebergTable;
  upgrade(formatVersion: 3): Promise<unknown>;
  updateSchema(schema: SchemaInput): Promise<unknown>;
  /** Partitions new files by the identity of these source columns. */
  partitionBy(columns: readonly { readonly id: number; readonly name: string }[]): Promise<unknown>;
  updateProperties(updates: Record<string, string>): Promise<unknown>;
  rowDelta(files: FileDelta, options: RowDeltaOptions): Promise<unknown>;
}

export interface Placement {
  readonly location?: string;
  readonly properties: Readonly<Record<string, string>>;
}

/** A definition for the location of the source, which a catalog may refuse because it holds files. */
type SharedDefinition = TableDefinition & { readonly location: string };

function isShared(definition: TableDefinition): definition is SharedDefinition {
  return definition.location !== undefined && definition.properties[metadataPath] !== undefined;
}

const metadataPath = 'write.metadata.path';
const dataPath = 'write.data.path';

/** Folder of the metadata files that a writer adds to the table. */
export function metadataFolder(table: IcebergTable): string {
  return table.properties()[metadataPath] ?? joinLocation(table.location(), 'metadata');
}

/** Folder of the data and delete files that a writer adds to the table. */
export function dataFolder(table: IcebergTable): string {
  return table.properties()[dataPath] ?? joinLocation(table.location(), 'data');
}

function catalogPlacement(source: string, location: string | undefined): Placement {
  if (location !== undefined) {
    return { location, properties: {} };
  }
  return {
    location: source,
    properties: {
      [metadataPath]: joinLocation(source, `${icebergFolder}/metadata`),
      [dataPath]: joinLocation(source, `${icebergFolder}/data`),
    },
  };
}

export type ChangeWork = (change: TableChange) => Promise<void>;

/** One Iceberg table, wherever its current version is recorded. */
export interface IcebergStore {
  /** Name of the table for messages. */
  readonly name: string;
  readonly io: WritableFileIO;
  /** Location that the table must have, when it is a directory. */
  readonly location: string | undefined;
  /** Location and folders for a new table that shows the files of `source`. */
  placement(source: string): Placement;
  load(signal?: AbortSignal): Promise<IcebergTable | undefined>;
  create(definition: TableDefinition, signal?: AbortSignal): Promise<IcebergTable>;
  /** When supported, publish the initial metadata and files in one step. */
  createWithChange?(
    definition: TableDefinition,
    work: ChangeWork,
    signal?: AbortSignal,
  ): Promise<IcebergTable>;
  /** Publishes a change to `table`, or fails with a conflict when the table moved on. */
  change(table: IcebergTable, work: ChangeWork, signal?: AbortSignal): Promise<IcebergTable>;
  /** Forgets snapshots older than the time in milliseconds, but never the current one. */
  expire(table: IcebergTable, olderThan: number, signal?: AbortSignal): Promise<IcebergTable>;
  /** Removes the table and its metadata. Data files stay. */
  drop(signal?: AbortSignal): Promise<void>;
}

export function icebergStore(target: IcebergLocation): IcebergStore {
  if (typeof target === 'string' || target instanceof URL) {
    return new DirectoryStore(localDirectory(target));
  }
  const { catalog, table, io = localFileIO, location } = target;
  const place = (source: string): Placement => catalogPlacement(source, location);
  return isRestCatalog(catalog)
    ? new RestStore(catalog, table, io, place)
    : new SqlStore(catalog, table, io, place);
}

function isRestCatalog(catalog: IcebergCatalog): catalog is RestStoreCatalog {
  return 'expireSnapshots' in catalog;
}

class DirectoryStore implements IcebergStore {
  readonly io = localFileIO;
  readonly name: string;
  readonly location: string;

  constructor(readonly directory: string) {
    this.name = directory;
    this.location = localLocation(directory);
  }

  placement(): Placement {
    return { properties: {} };
  }

  load(): Promise<LocalTable | undefined> {
    return unlessMissing(LocalTable.open(this.directory));
  }

  create({ schema, ...options }: TableDefinition, signal?: AbortSignal): Promise<LocalTable> {
    return creating(LocalTable.create(this.directory, schema, { ...options, ...withSignal(signal) }));
  }

  async createWithChange(
    { schema, ...options }: TableDefinition,
    work: ChangeWork,
    signal?: AbortSignal,
  ): Promise<LocalTable> {
    signal?.throwIfAborted();
    const metadata = join(this.directory, 'metadata');
    await mkdir(metadata, { recursive: true });
    const stage = await mkdtemp(join(metadata, '.xtable-'));
    try {
      // Keep the empty table private. Set the final location before writing any
      // manifests or delete files so they remain valid when the draft goes away.
      const draft = await LocalTable.create(stage, schema, { ...options, ...withSignal(signal) });
      const complete = await changeLocal(draft, work, signal, this.directory);
      const first = join(stage, 'first.json');
      const file = await open(first, 'wx');
      try {
        await file.writeFile(stringifyIcebergJson({ ...complete.metadata, 'metadata-log': [] }));
        await file.sync();
      } finally {
        await file.close();
      }
      signal?.throwIfAborted();
      // A hard link publishes a complete file and cannot replace another
      // creator's version. The version hint is optional and may already be newer.
      try {
        await link(first, join(metadata, 'v1.metadata.json'));
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === 'EEXIST') {
          throw changedMeanwhile(this.name, error);
        }
        throw error;
      }
      const hint = join(stage, 'hint');
      await writeFile(hint, '1')
        .then(() => link(hint, join(metadata, 'version-hint.text')))
        .catch(() => {});
      return await LocalTable.open(this.directory);
    } finally {
      await rm(stage, { recursive: true, force: true }).catch(() => {});
    }
  }

  change(table: IcebergTable, work: ChangeWork, signal?: AbortSignal): Promise<IcebergTable> {
    return changeLocal(table, work, signal);
  }

  expire(table: IcebergTable, olderThan: number, signal?: AbortSignal): Promise<IcebergTable> {
    return expireLocal(table, olderThan, signal);
  }

  async drop(): Promise<void> {
    await rm(join(this.directory, 'metadata'), { recursive: true, force: true });
  }
}

class SqlStore implements IcebergStore {
  readonly name: string;
  readonly location = undefined;

  constructor(
    readonly catalog: SqlStoreCatalog,
    readonly identifier: TableIdentifier,
    readonly io: WritableFileIO,
    readonly placement: IcebergStore['placement'],
  ) {
    this.name = identifierName(identifier);
  }

  load(signal?: AbortSignal): Promise<LocalTable | undefined> {
    return unlessMissing(this.catalog.loadTable(this.identifier, withSignal(signal)));
  }

  create(definition: TableDefinition, signal?: AbortSignal): Promise<LocalTable> {
    if (isShared(definition)) {
      return registering(this.catalog, this.identifier, this.io, definition, signal);
    }
    const { schema, ...options } = definition;
    return creating(this.catalog.createTable(this.identifier, schema, { ...options, ...withSignal(signal) }));
  }

  change(table: IcebergTable, work: ChangeWork, signal?: AbortSignal): Promise<IcebergTable> {
    return changeLocal(table, work, signal);
  }

  expire(table: IcebergTable, olderThan: number, signal?: AbortSignal): Promise<IcebergTable> {
    return expireLocal(table, olderThan, signal);
  }

  async drop(signal?: AbortSignal): Promise<void> {
    await this.catalog.dropTable(this.identifier, { purge: false, ...withSignal(signal) });
  }
}

class RestStore implements IcebergStore {
  readonly name: string;
  readonly location = undefined;

  constructor(
    readonly catalog: RestStoreCatalog,
    readonly identifier: TableIdentifier,
    readonly io: WritableFileIO,
    readonly placement: IcebergStore['placement'],
  ) {
    this.name = identifierName(identifier);
  }

  async load(signal?: AbortSignal): Promise<IcebergTable | undefined> {
    const table = await unlessMissing(this.catalog.loadTable(this.identifier, withSignal(signal)));
    return table && this.#open(table.metadataLocation);
  }

  async create(definition: TableDefinition, signal?: AbortSignal): Promise<IcebergTable> {
    const { schema, ...options } = definition;
    try {
      const table = await creating(
        this.catalog.createTable(this.identifier, schema, { ...options, ...withSignal(signal) }),
      );
      return await this.#open(table.metadataLocation);
    } catch (error) {
      if (!isShared(definition) || getIcebergErrorCode(error) !== 'INVALID_ARGUMENT') {
        throw error;
      }
    }
    const table = await registering(this.catalog, this.identifier, this.io, definition, signal);
    return this.#open(table.metadataLocation);
  }

  async change(table: IcebergTable, work: ChangeWork, signal?: AbortSignal): Promise<IcebergTable> {
    const response = await conflicting(
      this.catalog.transaction(
        this.identifier,
        (transaction) => {
          // The transaction loads the table itself, so another commit may already be in it.
          if (versionKey(transaction.table) !== versionKey(table)) {
            throw changedMeanwhile(this.name);
          }
          return work({
            get table() {
              return transaction.table;
            },
            upgrade: async (formatVersion) => transaction.upgrade(formatVersion),
            updateSchema: async (schema) => transaction.updateSchema(schema),
            partitionBy: async (columns) => transaction.updatePartitionSpec(identityFields(columns)),
            updateProperties: async (updates) => transaction.updateProperties(updates),
            rowDelta: (files, options) => transaction.rowDelta(files, options),
          });
        },
        { retries: 0, ...withSignal(signal) },
      ),
      this.name,
    );
    return this.#open(response.metadataLocation);
  }

  async expire(_table: IcebergTable, olderThan: number, signal?: AbortSignal): Promise<IcebergTable> {
    const response = await this.catalog.expireSnapshots(this.identifier, {
      olderThan,
      retainLast: 1,
      ...withSignal(signal),
    });
    return this.#open(response.metadataLocation);
  }

  async drop(signal?: AbortSignal): Promise<void> {
    await this.catalog.dropTable(this.identifier, { purge: false, ...withSignal(signal) });
  }

  #open(metadataLocation: string | undefined): Promise<IcebergTable> {
    if (metadataLocation === undefined) {
      throw new XTableError('UNSUPPORTED_FEATURE', `The catalog returned no metadata file for ${this.name}`);
    }
    if (this.io === localFileIO && !/^file:/i.test(metadataLocation)) {
      throw new XTableError(
        'INVALID_ARGUMENT',
        `Pass an io adapter to read ${this.name} from ${metadataLocation}`,
      );
    }
    return IcebergTable.fromMetadata(metadataLocation, this.io);
  }
}

function changeLocal(
  table: IcebergTable,
  work: ChangeWork,
  signal?: AbortSignal,
  location?: string,
): Promise<IcebergTable> {
  if (!(table instanceof LocalTable)) {
    throw new TypeError('Expected a table from this store');
  }
  const publish = table.transaction(async (transaction) => {
    if (location !== undefined) {
      await transaction.table.updateLocation(location);
    }
    await work({
      get table() {
        return transaction.table;
      },
      upgrade: (formatVersion) => transaction.table.upgrade(formatVersion),
      updateSchema: (schema) => transaction.table.updateSchema(schema),
      partitionBy: (columns) => transaction.table.updatePartitionSpec(identityFields(columns)),
      updateProperties: (updates) => transaction.table.updateProperties(updates),
      rowDelta: (files, options) => transaction.table.rowDelta(files, options),
    });
  }, withSignal(signal));
  return conflicting(publish, table.location());
}

function expireLocal(table: IcebergTable, olderThan: number, signal?: AbortSignal): Promise<IcebergTable> {
  if (!(table instanceof LocalTable)) {
    throw new TypeError('Expected a table from this store');
  }
  return table.expireSnapshots({ olderThan, retainLast: 1, ...withSignal(signal) });
}

function identityFields(columns: readonly { readonly id: number; readonly name: string }[]) {
  return columns.map(({ id, name }) => ({ 'source-id': id, name, transform: 'identity' }));
}

/** Identifies the version of a table without its metadata location, which not every catalog shares. */
function versionKey(table: IcebergTable): string {
  const { metadata } = table;
  return JSON.stringify([
    metadata['table-uuid'],
    String(metadata['last-updated-ms']),
    String(metadata['current-snapshot-id'] ?? ''),
    metadata['current-schema-id'],
    table.properties(),
  ]);
}

async function unlessMissing<Table>(table: Promise<Table>): Promise<Table | undefined> {
  try {
    return await table;
  } catch (error) {
    if (getIcebergErrorCode(error) === 'CATALOG_NOT_FOUND') {
      return;
    }
    throw error;
  }
}

/** Writes the first metadata file of a table and makes the catalog point to it. */
async function registering<Table>(
  catalog: {
    registerTable(id: TableIdentifier, location: string, options?: { signal?: AbortSignal }): Promise<Table>;
  },
  identifier: TableIdentifier,
  io: WritableFileIO,
  { schema, location, ...options }: SharedDefinition,
  signal?: AbortSignal,
): Promise<Table> {
  const metadata = createMetadata(location, schema, options);
  const folder = options.properties[metadataPath] ?? joinLocation(location, 'metadata');
  const path = joinLocation(folder, `00000-${randomUUID()}.metadata.json`);
  await io.write(path, Buffer.from(stringifyIcebergJson(metadata)), signal);
  try {
    return await creating(catalog.registerTable(identifier, path, withSignal(signal)));
  } catch (error) {
    if (getIcebergErrorCode(error) === 'INVALID_ARGUMENT' || error instanceof XTableError) {
      await io.delete(path).catch(() => {});
    }
    throw error;
  }
}

async function creating<Table>(table: Promise<Table>): Promise<Table> {
  try {
    return await table;
  } catch (error) {
    if (getIcebergErrorCode(error) === 'CATALOG_ALREADY_EXISTS' || isIcebergConflict(error)) {
      throw new XTableError('COMMIT_CONFLICT', 'Another sync created the table', { cause: error });
    }
    throw error;
  }
}

async function conflicting<Result>(commit: Promise<Result>, name: string): Promise<Result> {
  try {
    return await commit;
  } catch (error) {
    throw isIcebergConflict(error) ? changedMeanwhile(name, error) : error;
  }
}

export function isIcebergConflict(error: unknown): boolean {
  const code = getIcebergErrorCode(error);
  return code === 'COMMIT_CONFLICT' || code === 'COMMIT_BASE_REPLACED';
}

function changedMeanwhile(name: string, cause?: unknown): XTableError {
  return new XTableError('COMMIT_CONFLICT', `${name} changed during the sync`, { cause });
}

function withSignal(signal: AbortSignal | undefined): { signal?: AbortSignal } {
  return signal === undefined ? {} : { signal };
}

function identifierName({ namespace, name }: TableIdentifier): string {
  return [...namespace, name].join('.');
}
