import { rm } from 'node:fs/promises';
import { join } from 'node:path';
import { getIcebergErrorCode } from 'iceberg-typescript';
import type { PartitionSpec, SchemaInput } from 'iceberg-typescript/metadata';
import type { Catalog, RestCatalog, TableIdentifier } from 'iceberg-typescript/rest';
import { localFileIO } from 'iceberg-typescript/storage';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import { IcebergTable, LocalTable } from 'iceberg-typescript/table';
import type { FileDelta, RowDeltaOptions } from 'iceberg-typescript/table';
import { XTableError } from './errors.js';
import { localDirectory, localLocation } from './locations.js';
import type { IcebergLocation } from './types.js';

type RestStoreCatalog = Pick<
  RestCatalog,
  'loadTable' | 'createTable' | 'dropTable' | 'transaction' | 'expireSnapshots'
>;
type SqlStoreCatalog = Pick<Catalog<LocalTable>, 'loadTable' | 'createTable' | 'dropTable'>;

/** `RestCatalog`, `SQLiteCatalog` or `PostgreSQLCatalog` from `iceberg-typescript`. */
export type IcebergCatalog = RestStoreCatalog | SqlStoreCatalog;

export interface TableDefinition {
  readonly schema: SchemaInput;
  readonly partitionSpec: PartitionSpec;
  readonly formatVersion: 2 | 3;
  readonly properties: Record<string, string>;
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

export type ChangeWork = (change: TableChange) => Promise<void>;

/** One Iceberg table, wherever its current version is recorded. */
export interface IcebergStore {
  /** Name of the table for messages. */
  readonly name: string;
  readonly io: WritableFileIO;
  /** Location that the table must have, when the caller chose one. */
  readonly location: string | undefined;
  load(signal?: AbortSignal): Promise<IcebergTable | undefined>;
  create(definition: TableDefinition, signal?: AbortSignal): Promise<IcebergTable>;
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
  const { catalog, table, io = localFileIO } = target;
  return isRestCatalog(catalog) ? new RestStore(catalog, table, io) : new SqlStore(catalog, table, io);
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

  load(): Promise<LocalTable | undefined> {
    return unlessMissing(LocalTable.open(this.directory));
  }

  create({ schema, ...options }: TableDefinition, signal?: AbortSignal): Promise<LocalTable> {
    return creating(LocalTable.create(this.directory, schema, { ...options, ...withSignal(signal) }));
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
  ) {
    this.name = identifierName(identifier);
  }

  load(signal?: AbortSignal): Promise<LocalTable | undefined> {
    return unlessMissing(this.catalog.loadTable(this.identifier, withSignal(signal)));
  }

  create({ schema, ...options }: TableDefinition, signal?: AbortSignal): Promise<LocalTable> {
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
  ) {
    this.name = identifierName(identifier);
  }

  async load(signal?: AbortSignal): Promise<IcebergTable | undefined> {
    const table = await unlessMissing(this.catalog.loadTable(this.identifier, withSignal(signal)));
    return table && this.#open(table.metadataLocation);
  }

  async create({ schema, ...options }: TableDefinition, signal?: AbortSignal): Promise<IcebergTable> {
    const table = await creating(
      this.catalog.createTable(this.identifier, schema, { ...options, ...withSignal(signal) }),
    );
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

function changeLocal(table: IcebergTable, work: ChangeWork, signal?: AbortSignal): Promise<IcebergTable> {
  if (!(table instanceof LocalTable)) {
    throw new TypeError('Expected a table from this store');
  }
  const publish = table.transaction(
    (transaction) =>
      work({
        get table() {
          return transaction.table;
        },
        upgrade: (formatVersion) => transaction.table.upgrade(formatVersion),
        updateSchema: (schema) => transaction.table.updateSchema(schema),
        partitionBy: (columns) => transaction.table.updatePartitionSpec(identityFields(columns)),
        updateProperties: (updates) => transaction.table.updateProperties(updates),
        rowDelta: (files, options) => transaction.table.rowDelta(files, options),
      }),
    withSignal(signal),
  );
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

async function creating<Table>(table: Promise<Table>): Promise<Table> {
  try {
    return await table;
  } catch (error) {
    if (getIcebergErrorCode(error) === 'CATALOG_ALREADY_EXISTS') {
      throw new XTableError('COMMIT_CONFLICT', 'Another sync created the table', { cause: error });
    }
    throw error;
  }
}

async function conflicting<Result>(commit: Promise<Result>, name: string): Promise<Result> {
  try {
    return await commit;
  } catch (error) {
    const code = getIcebergErrorCode(error);
    if (code === 'COMMIT_CONFLICT' || code === 'COMMIT_BASE_REPLACED') {
      throw changedMeanwhile(name, error);
    }
    throw error;
  }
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
