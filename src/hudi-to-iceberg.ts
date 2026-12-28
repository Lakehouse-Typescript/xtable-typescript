import { realpath } from 'node:fs/promises';
import { join } from 'node:path';
import type { IcebergTable } from 'iceberg-typescript/table';
import { sameFields } from './delta-to-iceberg/schema.js';
import { XTableError } from './errors.js';
import { openHudi, hudiFields, hudiFiles } from './hudi-files.js';
import { icebergPreviewState, type IcebergPreviewState } from './iceberg-preview.js';
import { icebergFolder, icebergStore, type ChangeWork } from './iceberg-store.js';
import { localDirectory, localLocation, localPaths, pathWithin, resolvedDirectory } from './locations.js';
import { nameMappingProperty } from './name-mapping.js';
import { sourceFormatProperty } from './origin.js';
import { checkSyncOptions, retryConflicts } from './options.js';
import type { FileChanges, SyncOptions, SyncStatus } from './types.js';

export interface HudiToIcebergOptions extends Omit<SyncOptions, 'rebuild'> {
  /** A local Iceberg mirror. Defaults to _iceberg in the Hudi table. */
  readonly target?: string | URL;
}

interface HudiToIcebergDetails extends FileChanges {
  readonly status: SyncStatus;
  readonly formatVersion: 2;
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
    table.spec().fields.length ||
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

/** Expose a local Hudi Copy-on-Write snapshot through Iceberg v2 metadata. */
export function syncHudiToIceberg(
  source: string | URL,
  options: HudiToIcebergOptions & { readonly dryRun: true },
): Promise<HudiToIcebergPreview>;
export function syncHudiToIceberg(
  source: string | URL,
  options?: HudiToIcebergOptions & { readonly dryRun?: false },
): Promise<HudiToIcebergResult>;
export function syncHudiToIceberg(
  source: string | URL,
  options: HudiToIcebergOptions,
): Promise<HudiToIcebergResult | HudiToIcebergPreview>;
export async function syncHudiToIceberg(
  source: string | URL,
  options: HudiToIcebergOptions = {},
): Promise<HudiToIcebergResult | HudiToIcebergPreview> {
  const { concurrency, signal, dryRun = false } = checkSyncOptions(options);
  const root = localDirectory(source);
  const target = options.target === undefined ? join(root, icebergFolder) : localDirectory(options.target);
  const store = icebergStore(target);
  const details = await retryConflicts<HudiToIcebergDetails>(signal, async () => {
    const table = await openHudi(root, signal);
    const directory = await realpath(root);
    const id = localLocation(directory);
    const instant = table.instant ?? '';
    const resolved = await resolvedDirectory(target);
    const inside = pathWithin(directory, resolved);
    if (pathWithin(resolved, directory) !== undefined || (inside !== undefined && inside !== icebergFolder)) {
      throw new XTableError(
        'INVALID_ARGUMENT',
        'Use _iceberg or a separate directory outside the Hudi table',
      );
    }
    let mirror = await store.load(signal);
    if (mirror) {
      assertMirror(mirror, id, instant);
      await checkMirrorLocation(mirror, target, resolved);
    }
    const fields = hudiFields(table, mirror);
    const schemaChanged = !!mirror && !sameFields(mirror.schema.fields, fields);
    const { files, mapping } = await hudiFiles(table, directory, fields, concurrency, signal);
    const live = new Map(((await mirror?.planFiles()) ?? []).map(({ file }) => [file.path, file]));
    const added = files.filter((file) => {
      const before = live.get(file.path);
      if (!before) {
        return true;
      }
      if (before.fileSize !== file.fileSize || before.recordCount !== file.recordCount) {
        throw new XTableError('UNREADABLE_FILE', 'Hudi changed a data file in place: ' + file.path);
      }
      live.delete(file.path);
      return false;
    });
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
    if (!dryRun && status !== 'up-to-date') {
      signal?.throwIfAborted();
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
              schema: { type: 'struct', 'schema-id': 0, fields },
              partitionSpec: { 'spec-id': 0, fields: [] },
              formatVersion: 2,
              properties: {
                [sourceFormatProperty]: 'HUDI',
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
      snapshotId: mirror?.currentSnapshot()?.['snapshot-id'],
      metadataLocation: mirror?.metadataLocation,
      filesAdded: added.length,
      filesRemoved: removed.length,
      deletesUpdated: 0,
      schemaChanged,
      warnings: [],
    };
  });
  return dryRun
    ? { ...details, ...icebergPreviewState(details.metadataLocation) }
    : { ...details, dryRun: false };
}
