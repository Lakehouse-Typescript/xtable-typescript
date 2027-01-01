import { getIcebergErrorCode } from 'iceberg-typescript';
import type { PartitionSpec, SchemaInput } from 'iceberg-typescript/metadata';
import type {
  Catalog,
  RegisterableCatalog,
  RestCatalog,
  RestTransaction,
  TableIdentifier,
} from 'iceberg-typescript/rest';
import { localFileIO } from 'iceberg-typescript/storage';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import { IcebergTable, LocalTable } from 'iceberg-typescript/table';
import type { FileDelta, LocalTransaction, RowDeltaOptions } from 'iceberg-typescript/table';
import { sameFields } from './delta-to-iceberg/schema.js';
import { XTableError } from './errors.js';
import { publishLocal } from './local-publication.js';
import { decodeDeltaPath, joinLocation, localDirectory, localLocation } from './locations.js';
import type { IcebergLocation } from './types.js';

/**
 * Folder of the Iceberg table inside of a Delta table. Delta's VACUUM leaves folders alone when their
 * name starts with an underscore.
 */
export const icebergFolder = '_iceberg';

export type RestStoreCatalog = Pick<
  RestCatalog,
  'loadTable' | 'registerTable' | 'transaction' | 'expireSnapshots'
> &
  Partial<Pick<RestCatalog, 'createTable' | 'dropTable' | 'createTransaction' | 'replaceTransaction'>>;

/** SQL catalogs publish a complete mirror through one local table transaction. */
export type SqlStoreTransaction = (
  identifier: TableIdentifier,
  schema: SchemaInput,
  work: (transaction: LocalTransaction) => Promise<void>,
  options: Omit<TableDefinition, 'schema'>,
  writeOptions: { signal?: AbortSignal },
) => Promise<LocalTable>;

export type SqlStoreCatalog = Pick<Catalog<LocalTable>, 'loadTable'> &
  Partial<Pick<Catalog<LocalTable>, 'createTable' | 'dropTable'>> &
  RegisterableCatalog<LocalTable> & {
    createTransaction?: SqlStoreTransaction;
    replaceTransaction?: SqlStoreTransaction;
  };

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
  readonly table: IcebergTable<string | undefined>;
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

const metadataPath = 'write.metadata.path';
const dataPath = 'write.data.path';

/** Folder of the metadata files that a writer adds to the table. */
export function metadataFolder(table: IcebergTable): string {
  return table.properties()[metadataPath] ?? joinLocation(table.location(), 'metadata');
}

/** Folder of the data and delete files that a writer adds to the table. */
export function dataFolder(table: TableChange['table']): string {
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
  readonly catalog?: IcebergCatalog;
  /** Location that the table must have, when it is a directory. */
  readonly location: string | undefined;
  /** Location and folders for a new table that shows the files of `source`. */
  placement(source: string): Placement;
  load(signal?: AbortSignal): Promise<IcebergTable | undefined>;
  /** Publish a complete new mirror, replacing only the version we inspected. */
  publish(
    definition: TableDefinition,
    previous: IcebergTable | undefined,
    work: ChangeWork,
    signal?: AbortSignal,
  ): Promise<IcebergTable>;
  /** Publishes a change to `table`, or fails with a conflict when the table moved on. */
  change(table: IcebergTable, work: ChangeWork, signal?: AbortSignal): Promise<IcebergTable>;
  /** Forgets snapshots older than the time in milliseconds, but never the current one. */
  expire(table: IcebergTable, olderThan: number, signal?: AbortSignal): Promise<IcebergTable>;
}

export function icebergStore(target: IcebergLocation): IcebergStore {
  if (typeof target === 'string' || target instanceof URL) {
    return new DirectoryStore(localDirectory(target));
  }
  const { catalog, table, io = localFileIO, location } = target;
  const identifier = { namespace: [...table.namespace], name: table.name };
  const place = (source: string): Placement => catalogPlacement(source, location);
  return isRestCatalog(catalog)
    ? new RestStore(catalog, identifier, io, place)
    : new SqlStore(catalog, identifier, io, place);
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

  publish(
    { schema, ...options }: TableDefinition,
    previous: IcebergTable | undefined,
    work: ChangeWork,
    signal?: AbortSignal,
  ): Promise<IcebergTable> {
    if (previous && !(previous instanceof LocalTable)) {
      throw new TypeError('Expected a table from this store');
    }
    return publishLocal(
      this.directory,
      previous,
      async (stage) => {
        const draft = await LocalTable.create(stage, schema, { ...options, ...withSignal(signal) });
        const complete = await changeLocal(draft, work, signal, this.directory);
        const current = await this.load();
        if (
          current?.metadataVersion !== previous?.metadataVersion ||
          (current && previous && versionKey(current) !== versionKey(previous))
        ) {
          throw changedMeanwhile(this.name);
        }
        return complete;
      },
      signal,
    );
  }

  change(table: IcebergTable, work: ChangeWork, signal?: AbortSignal): Promise<IcebergTable> {
    return changeLocal(table, work, signal);
  }

  expire(table: IcebergTable, olderThan: number, signal?: AbortSignal): Promise<IcebergTable> {
    return expireLocal(table, olderThan, signal);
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

  async publish(
    definition: TableDefinition,
    previous: IcebergTable | undefined,
    work: ChangeWork,
    signal?: AbortSignal,
  ): Promise<LocalTable> {
    if (!previous && (definition.properties[metadataPath] !== undefined || !this.catalog.createTransaction)) {
      return registering(this.catalog, this.identifier, this.io, definition, work, signal);
    }
    const { schema, ...options } = definition;
    const commit = previous ? this.catalog.replaceTransaction : this.catalog.createTransaction;
    if (!commit) {
      throw needsTransaction(this.name);
    }
    return creating(
      commit.call(
        this.catalog,
        this.identifier,
        schema,
        (transaction) => {
          checkDraft(transaction.table, previous, definition, this.name);
          return work(localChange(transaction));
        },
        options,
        withSignal(signal),
      ),
    );
  }

  change(table: IcebergTable, work: ChangeWork, signal?: AbortSignal): Promise<IcebergTable> {
    return changeLocal(table, work, signal);
  }

  expire(table: IcebergTable, olderThan: number, signal?: AbortSignal): Promise<IcebergTable> {
    return expireLocal(table, olderThan, signal);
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

  async publish(
    definition: TableDefinition,
    previous: IcebergTable | undefined,
    work: ChangeWork,
    signal?: AbortSignal,
  ): Promise<IcebergTable> {
    const run = (transaction: RestTransaction<string | undefined>) => {
      checkDraft(transaction.table, previous, definition, this.name);
      return work(restChange(transaction));
    };
    if (previous) {
      if (!this.catalog.replaceTransaction) {
        throw needsTransaction(this.name);
      }
      const result = await creating(
        this.catalog.replaceTransaction(this.identifier, definition, run, withSignal(signal)),
      );
      return this.#open(result.metadataLocation);
    }
    if (this.catalog.createTransaction) {
      let started = false;
      try {
        const result = await creating(
          this.catalog.createTransaction(
            this.identifier,
            definition,
            (transaction) => {
              started = true;
              return run(transaction);
            },
            withSignal(signal),
          ),
        );
        return await this.#open(result.metadataLocation);
      } catch (error) {
        // Some REST catalogs only stage managed tables. Register a complete
        // external table instead, but never replay work after it has started.
        const code = getIcebergErrorCode(error);
        if (
          started ||
          (code !== 'INVALID_ARGUMENT' && code !== 'UNSUPPORTED_FEATURE') ||
          typeof this.catalog.registerTable !== 'function' ||
          !definition.location
        ) {
          throw error;
        }
      }
    }
    const table = await registering(this.catalog, this.identifier, this.io, definition, work, signal);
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
          return work(restChange(transaction));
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
    await work(localChange(transaction));
  }, withSignal(signal));
  return conflicting(publish, table.location());
}

function localChange(transaction: LocalTransaction): TableChange {
  return {
    get table() {
      return transaction.table;
    },
    upgrade: (formatVersion) => transaction.table.upgrade(formatVersion),
    updateSchema: (schema) => transaction.table.updateSchema(schema),
    partitionBy: (columns) => transaction.table.updatePartitionSpec(identityFields(columns)),
    updateProperties: (updates) => transaction.table.updateProperties(updates),
    rowDelta: (files, options) => transaction.table.rowDelta(files, options),
  };
}

function restChange(transaction: RestTransaction<string | undefined>): TableChange {
  return {
    get table() {
      return transaction.table;
    },
    upgrade: async (formatVersion) => transaction.upgrade(formatVersion),
    updateSchema: async (schema) => transaction.updateSchema(schema),
    partitionBy: async (columns) => transaction.updatePartitionSpec(identityFields(columns)),
    updateProperties: async (updates) => transaction.updateProperties(updates),
    rowDelta: (files, options) => transaction.rowDelta(files, options),
  };
}

export function needsTransaction(name: string): XTableError {
  return new XTableError(
    'UNSUPPORTED_FEATURE',
    `Publishing ${name} requires a catalog transaction. Choose a new --target.`,
  );
}

function checkDraft(
  draft: TableChange['table'],
  previous: IcebergTable | undefined,
  definition: TableDefinition,
  name: string,
) {
  if (previous && draft.metadataLocation !== previous.metadataLocation) {
    throw changedMeanwhile(name);
  }
  // Replacement transactions can reassign field IDs to preserve history.
  // The IDs must agree with the plan and the Parquet files we just checked.
  if (!sameFields(draft.schema.fields, definition.schema.fields)) {
    throw new XTableError(
      'UNSUPPORTED_FEATURE',
      `The catalog assigned different field IDs to ${name}. Choose a new --target.`,
    );
  }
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

/** A catalog may require registration when Delta already occupies the table location. */
async function registering<Table>(
  catalog: {
    registerTable(id: TableIdentifier, location: string, options?: { signal?: AbortSignal }): Promise<Table>;
  },
  identifier: TableIdentifier,
  io: WritableFileIO,
  { schema, location, ...options }: TableDefinition,
  work: ChangeWork,
  signal?: AbortSignal,
): Promise<Table> {
  // Use a private catalog pointer so the public name only ever points to a
  // complete snapshot. All files are written directly through the target IO.
  if (!location) {
    throw needsTransaction(identifierName(identifier));
  }
  const { SQLiteCatalog } = await import('iceberg-typescript/catalog-sql');
  const root = location.replace(/\/+$/, '');
  const last = root.lastIndexOf('/');
  const warehouse = root.slice(0, last);
  const component = root.slice(last + 1);
  const shared = options.properties[metadataPath] !== undefined;
  const name = location.startsWith('file:') ? component : decodeDeltaPath(component);
  const stage = await SQLiteCatalog.open(':memory:', { name: 'xtable', warehouse, fileIO: io });
  let path: string;
  try {
    const complete = await stage.createTransaction(
      { namespace: [], name },
      schema,
      (transaction) => {
        if (shared && transaction.table.location() !== location) {
          throw new XTableError('INVALID_ARGUMENT', `Choose an explicit catalog location for ${location}`);
        }
        return work(localChange(transaction));
      },
      shared ? options : { ...options, location },
      withSignal(signal),
    );
    path = complete.metadataLocation;
  } finally {
    await stage.close();
  }
  signal?.throwIfAborted();
  // A retried request can report a conflict with its own accepted registration.
  // Leave the files in place and let the next attempt inspect the catalog.
  return creating(catalog.registerTable(identifier, path, withSignal(signal)));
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
