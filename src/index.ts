export { syncDeltaToIceberg } from './delta-to-iceberg/sync.js';
export type { DeltaToIcebergOptions, DeltaToIcebergResult } from './delta-to-iceberg/sync.js';
export { syncIcebergToDelta } from './iceberg-to-delta/sync.js';
export type { IcebergToDeltaOptions, IcebergToDeltaResult } from './iceberg-to-delta/sync.js';
export type { IcebergCatalog } from './iceberg-store.js';
export type {
  DeltaLocation,
  DeltaStorageLocation,
  FileChanges,
  IcebergCatalogTable,
  IcebergLocation,
  SyncOptions,
  SyncStatus,
} from './types.js';
export { XTableError, getXTableErrorCode } from './errors.js';
export type { XTableErrorCode } from './errors.js';
