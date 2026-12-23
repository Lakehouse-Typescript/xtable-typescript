import type { DeltaStorage } from 'delta-typescript';
import type { IcebergCatalog } from './iceberg-store.js';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type { TableIdentifier } from 'iceberg-typescript/rest';

/** A Delta table behind a storage adapter, such as `S3Storage` from `delta-typescript/s3`. */
export interface DeltaStorageLocation {
  readonly storage: DeltaStorage;
  /** Absolute URI of the table root, for example `s3://bucket/orders`. */
  readonly location: string;
}

/** A local directory, a `file:` URL, or a table behind a storage adapter. */
export type DeltaLocation = string | URL | DeltaStorageLocation;

/** An Iceberg table in a REST or SQL catalog of `iceberg-typescript`. */
export interface IcebergCatalogTable {
  readonly catalog: IcebergCatalog;
  readonly table: TableIdentifier;
  /**
   * Location for a new table. Defaults to the Delta table, with the metadata in its `_iceberg` folder,
   * because many catalogs only give access to files below the location of a table.
   */
  readonly location?: string;
  /** Reads and writes the files of the table. Local files need no adapter. */
  readonly io?: WritableFileIO;
}

/** A local directory, a `file:` URL, or a table in a catalog. */
export type IcebergLocation = string | URL | IcebergCatalogTable;

export interface SyncOptions {
  /** Plan the sync and check every file, then return without writing. */
  readonly dryRun?: boolean;
  /** Discard the target metadata and build it again from the current source version. */
  readonly rebuild?: boolean;
  /** Files to read at the same time. Defaults to 16. */
  readonly concurrency?: number;
  readonly signal?: AbortSignal;
}

export type SyncStatus = 'created' | 'updated' | 'up-to-date';

export interface FileChanges {
  readonly filesAdded: number;
  readonly filesRemoved: number;
  /** Data files whose deleted rows changed. */
  readonly deletesUpdated: number;
  readonly schemaChanged: boolean;
  readonly warnings: readonly string[];
}
