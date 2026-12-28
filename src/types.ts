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

/** Read side of a Hudi storage adapter. Keeps the Hudi package optional for other syncs. */
export interface HudiStorageReader {
  /** Absolute object storage URI of the table root, for example `s3://bucket/orders`. */
  readonly location: string;
  list(
    directory: string,
    signal?: AbortSignal,
  ): Promise<
    readonly {
      readonly name: string;
      readonly directory: boolean;
      readonly size: number;
    }[]
  >;
  stat(key: string, signal?: AbortSignal): Promise<{ readonly size: number } | undefined>;
  read(
    key: string,
    range?: { readonly start: number; readonly end: number },
    signal?: AbortSignal,
  ): Promise<Uint8Array>;
}

/** A local directory, a `file:` URL, or a Hudi object storage adapter. */
export type HudiLocation = string | URL | HudiStorageReader;

/** An Iceberg table in a REST or SQL catalog of `iceberg-typescript`. */
export interface IcebergCatalogTable {
  readonly catalog: IcebergCatalog;
  readonly table: TableIdentifier;
  /**
   * Location for a new table. Defaults to the source table, with the metadata in its `_iceberg` folder,
   * because many catalogs only give access to files below the location of a table.
   */
  readonly location?: string;
  /** Reads and writes the files of the table. Local files need no adapter. */
  readonly io?: WritableFileIO;
}

/** A local directory, a `file:` URL, or a table in a catalog. */
export type IcebergLocation = string | URL | IcebergCatalogTable;

export interface SyncOptions {
  /** Validate and report planned changes in a read-only preview. */
  readonly dryRun?: boolean;
  /** Publish a full replacement from the current source version. */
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
