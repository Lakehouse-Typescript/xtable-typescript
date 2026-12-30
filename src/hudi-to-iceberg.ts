import { realpath } from 'node:fs/promises';
import { join } from 'node:path';
import type { IcebergTable } from 'iceberg-typescript/table';
import { sameFields } from './delta-to-iceberg/schema.js';
import { XTableError } from './errors.js';
import { openHudi, hudiFiles } from './hudi-files.js';
import { planHudiSchema } from './hudi-schema.js';
import { partitionMarker } from './hudi-partitions.js';
import { icebergPreviewState, type IcebergPreviewState } from './iceberg-preview.js';
import { icebergFolder, icebergStore, type ChangeWork } from './iceberg-store.js';
import {
  localDirectory,
  localLocation,
  localPaths,
  pathWithin,
  resolvedDirectory,
  storageKey,
} from './locations.js';
import { nameMappingProperty } from './name-mapping.js';
import { sourceFormatProperty } from './origin.js';
import { checkSyncOptions, retryConflicts } from './options.js';
import type {
  FileChanges,
  HudiLocation,
  HudiStorageReader,
  IcebergCatalogTable,
  IcebergLocation,
  SyncOptions,
  SyncStatus,
} from './types.js';

export interface HudiToIcebergOptions extends Omit<SyncOptions, 'rebuild'> {
  /** Publish exactly this completed Hudi instant, such as the sourceInstant of a preview. */
  readonly sourceInstant?: string;
  /** A catalog table or directory. Defaults to _iceberg inside a local Hudi table. */
  readonly target?: IcebergLocation;
}

interface HudiToIcebergDetails extends FileChanges {
  readonly status: SyncStatus;
  readonly formatVersion: 2;
  /** Identity partition columns of the planned or published Iceberg mirror, in spec order. */
  readonly partitionBy: readonly string[];
  readonly sourceInstant: string | undefined;
  readonly snapshotId: bigint | undefined;
  readonly metadataLocation: string | undefined;
}

export type HudiToIcebergPreview = HudiToIcebergDetails & IcebergPreviewState;
export type HudiToIcebergResult = HudiToIcebergDetails & { readonly dryRun: false };

const sourceId = 'xtable.source.id';
const version = 'xtable.source.version';
const snapshot = 'xtable.target.snapshot-id';
const schemaId = 'xtable.target.schema-id';

function snapshotId(table: IcebergTable<string | undefined>) {
  return String(table.currentSnapshot()?.['snapshot-id'] ?? '');
}

function assertMirror(table: IcebergTable, source: string, instant: string) {
  const props = table.properties();
  if (props[sourceFormatProperty] !== 'HUDI' || props[sourceId] !== source) {
    throw new XTableError('TARGET_MISMATCH', 'This Iceberg table is not a mirror of the supplied Hudi table');
  }
  if (
    (props[snapshot] ?? '') !== snapshotId(table) ||
    (props[schemaId] ?? '0') !== String(table.schema['schema-id']) ||
    table.spec()['spec-id'] !== 0 ||
    props['gc.enabled'] !== 'false'
  ) {
    throw new XTableError('TARGET_CHANGED', 'The Iceberg mirror was changed outside XTable');
  }
  if ((props[version] ?? '') > instant) {
    throw new XTableError('TARGET_MISMATCH', 'The Hudi snapshot is older than the current mirror');
  }
}

async function checkMirrorLocation(mirror: IcebergTable, target: string, resolved: string) {
  if (mirror.location() === localLocation(target)) {
    return;
  }
  const [declared] = localPaths(mirror.location());
  if (!declared || (await resolvedDirectory(declared)) !== resolved) {
    throw new XTableError(
      'TARGET_MISMATCH',
      `The mirror at ${target} points to ${mirror.location()}. Choose a fresh target directory.`,
    );
  }
}

function hudiRoot(source: HudiLocation): string | HudiStorageReader {
  if (typeof source === 'string' || source instanceof URL) {
    return localDirectory(source);
  }
  return {
    location: source.location,
    list: (...args) => source.list(...args),
    stat: (...args) => source.stat(...args),
    read: (...args) => source.read(...args),
  };
}

function catalogTarget({ catalog, table, io, location }: IcebergCatalogTable): IcebergCatalogTable {
  return { catalog, table, ...(io && { io }), ...(location !== undefined && { location }) };
}

function targetFor(
  root: string | HudiStorageReader,
  requested?: IcebergLocation,
): string | IcebergCatalogTable {
  const target =
    requested && typeof requested !== 'string' && !(requested instanceof URL)
      ? catalogTarget(requested)
      : requested;
  if (typeof root === 'string') {
    return typeof target === 'string' || target instanceof URL
      ? localDirectory(target)
      : (target ?? join(root, icebergFolder));
  }
  if (
    !/^[a-z][a-z\d+.-]*:\/\/[^/]/i.test(root.location) ||
    /^file:/i.test(root.location) ||
    /[?#\\\r\n]/.test(root.location) ||
    root.location.split('/').some((part) => part === '.' || part === '..')
  ) {
    throw new XTableError('INVALID_ARGUMENT', 'Supply a Hudi storage adapter with an absolute table URI');
  }
  if (!target || typeof target === 'string' || target instanceof URL || !target.io) {
    throw new XTableError(
      'INVALID_ARGUMENT',
      'A Hudi table in object storage needs a catalog target with io',
    );
  }
  if (target.location !== undefined) {
    const source = storageKey(root.location);
    const location = storageKey(target.location);
    if (
      source === location ||
      source.startsWith(location + '/') ||
      (location.startsWith(source + '/') && location !== source + '/' + icebergFolder)
    ) {
      throw new XTableError(
        'INVALID_ARGUMENT',
        'Use the default catalog placement or a separate Iceberg location',
      );
    }
  }
  return target;
}

async function checkLocalTarget(
  directory: string,
  target: string | IcebergCatalogTable,
  mirror?: IcebergTable,
) {
  const catalog = typeof target !== 'string';
  let path: string | undefined;
  if (catalog) {
    path = target.location === undefined ? join(directory, icebergFolder) : localPaths(target.location)[0];
  } else {
    path = target;
  }
  if (!path) {
    return;
  }
  const resolved = await resolvedDirectory(path);
  const inside = pathWithin(directory, resolved);
  if (pathWithin(resolved, directory) !== undefined || (inside !== undefined && inside !== icebergFolder)) {
    throw new XTableError('INVALID_ARGUMENT', 'Use _iceberg or a separate directory outside the Hudi table');
  }
  if (mirror && !catalog) {
    await checkMirrorLocation(mirror, path, resolved);
  }
}

function checkedOptions(options: HudiToIcebergOptions) {
  const checked = checkSyncOptions(options);
  const { sourceInstant } = checked;
  if (sourceInstant !== undefined && (typeof sourceInstant !== 'string' || !/^\d+$/u.test(sourceInstant))) {
    throw new XTableError('INVALID_ARGUMENT', 'sourceInstant must be a Hudi commit instant in digits');
  }
  return checked;
}

/** Expose a Hudi Copy-on-Write snapshot through Iceberg v2 metadata. */
export function syncHudiToIceberg(
  source: HudiLocation,
  options: HudiToIcebergOptions & { readonly dryRun: true },
): Promise<HudiToIcebergPreview>;
export function syncHudiToIceberg(
  source: HudiLocation,
  options?: HudiToIcebergOptions & { readonly dryRun?: false },
): Promise<HudiToIcebergResult>;
export function syncHudiToIceberg(
  source: HudiLocation,
  options: HudiToIcebergOptions,
): Promise<HudiToIcebergResult | HudiToIcebergPreview>;
export async function syncHudiToIceberg(
  source: HudiLocation,
  options: HudiToIcebergOptions = {},
): Promise<HudiToIcebergResult | HudiToIcebergPreview> {
  const { concurrency, signal, dryRun = false, sourceInstant, target: requested } = checkedOptions(options);
  const root = hudiRoot(source);
  const target = targetFor(root, requested);
  const store = icebergStore(target);
  const details = await retryConflicts<HudiToIcebergDetails>(signal, async () => {
    let mirror = await store.load(signal);
    const table = await openHudi(root, signal, sourceInstant);
    const directory = typeof root === 'string' ? await realpath(root) : root;
    const id =
      typeof directory === 'string' ? localLocation(directory) : directory.location.replace(/\/+$/, '');
    const instant = table.instant ?? '';
    if (mirror) {
      assertMirror(mirror, id, instant);
    }
    if (typeof directory === 'string') {
      await checkLocalTarget(directory, target, mirror);
    }
    const { properties, ...placement } = store.placement(id);
    const schema = planHudiSchema(table, mirror);
    const { fields } = schema;
    const schemaChanged = !!mirror && !sameFields(mirror.schema.fields, fields);
    const { files, mapping, live, partitionSpec, partitionBy, warnings } = await hudiFiles(
      table,
      directory,
      schema,
      mirror,
      concurrency,
      signal,
    );
    const added = files.filter((file) => !live.delete(file.path));
    const removed = [...live.keys()];
    const props = mirror?.properties();
    const changed =
      schemaChanged ||
      added.length > 0 ||
      removed.length > 0 ||
      props?.[version] !== instant ||
      props[nameMappingProperty] !== mapping;
    let status: SyncStatus = 'created';
    if (mirror) {
      status = changed ? 'updated' : 'up-to-date';
    }
    signal?.throwIfAborted();
    if (!dryRun && status !== 'up-to-date') {
      const work: ChangeWork = async (change) => {
        if (schemaChanged) {
          await change.updateSchema({ type: 'struct', 'schema-id': 0, fields });
        }
        if (added.length || removed.length) {
          await change.rowDelta(
            { addDataFiles: added, removeDataFiles: removed },
            {
              expectedSnapshotId: change.table.currentSnapshot()?.['snapshot-id'] ?? null,
              retries: 0,
              trustFileMetadata: true,
              snapshotSummary: { [sourceFormatProperty]: 'HUDI', [version]: instant },
            },
          );
        }
        await change.updateProperties({
          [version]: instant,
          [snapshot]: snapshotId(change.table),
          [schemaId]: String(change.table.schema['schema-id']),
          [nameMappingProperty]: mapping,
        });
      };
      mirror = mirror
        ? await store.change(mirror, work, signal)
        : await store.publish(
            {
              ...placement,
              schema: { type: 'struct', 'schema-id': 0, fields },
              partitionSpec,
              formatVersion: 2,
              properties: {
                ...properties,
                [sourceFormatProperty]: 'HUDI',
                [partitionMarker]: JSON.stringify(partitionBy),
                [sourceId]: id,
                [nameMappingProperty]: mapping,
                'gc.enabled': 'false',
              },
            },
            undefined,
            work,
            signal,
          );
    }
    return {
      status,
      formatVersion: 2,
      sourceInstant: table.instant,
      partitionBy,
      snapshotId: mirror?.currentSnapshot()?.['snapshot-id'],
      metadataLocation: mirror?.metadataLocation,
      filesAdded: added.length,
      filesRemoved: removed.length,
      deletesUpdated: 0,
      schemaChanged,
      warnings,
    };
  });
  return dryRun
    ? { ...details, ...icebergPreviewState(details.metadataLocation) }
    : { ...details, dryRun: false };
}
