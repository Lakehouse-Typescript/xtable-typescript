import type { DeepReadonly } from 'iceberg-typescript';
import { EntryStatus, ManifestContent, readManifest, readManifestList } from 'iceberg-typescript/manifests';
import type { ManifestFile } from 'iceberg-typescript/manifests';
import { indexSchema, schemaFor, specsFor } from 'iceberg-typescript/metadata';
import type { Snapshot } from 'iceberg-typescript/metadata';
import type { IcebergTable } from 'iceberg-typescript/table';
import { mapConcurrent } from '../concurrency.js';
import type { IcebergStore } from '../iceberg-store.js';
import { joinLocation } from '../locations.js';
import { mappedNames, readNameMapping } from '../name-mapping.js';
import { deleteFilePrefix } from './deletes.js';

type RetainedSnapshot = DeepReadonly<Snapshot>;

export interface HistoryOptions {
  /** Age in milliseconds after which a snapshot is forgotten. */
  readonly retentionMs: number;
  readonly concurrency: number;
  readonly signal: AbortSignal | undefined;
}

/** Expires snapshots that Delta may no longer have the files for, and removes their metadata. */
export async function trimHistory(
  table: IcebergTable,
  store: IcebergStore,
  options: HistoryOptions,
): Promise<IcebergTable> {
  const now = Date.now();
  const older = olderSnapshots(table);
  // A snapshot is also gone for good when its columns no longer map to names in the data files.
  const unreadable = older.filter((snapshot) => !isMapped(table, snapshot)).map(timestampOf);
  const cutoff = Math.max(now - options.retentionMs, ...unreadable.map((time) => time + 1));
  if (!older.some((snapshot) => timestampOf(snapshot) < cutoff)) {
    return table;
  }
  const trimmed = await store.expire(table, cutoff, options.signal);
  await removeUnusedFiles(trimmed, store, now - options.retentionMs, options);
  return trimmed;
}

function olderSnapshots(table: IcebergTable): readonly RetainedSnapshot[] {
  const current = table.metadata['current-snapshot-id'];
  return (table.metadata.snapshots ?? []).filter((snapshot) => snapshot['snapshot-id'] !== current);
}

function timestampOf(snapshot: RetainedSnapshot): number {
  return Number(snapshot['timestamp-ms']);
}

function isMapped({ metadata }: IcebergTable, snapshot: RetainedSnapshot): boolean {
  const names = mappedNames(readNameMapping(metadata.properties ?? {}));
  const schema = schemaFor(metadata, snapshot['schema-id'] ?? metadata['current-schema-id']);
  return [...indexSchema(schema).keys()].every((id) => names.has(id));
}

/**
 * Deletes metadata and delete files that no snapshot uses. Only files with names that this package
 * or an Iceberg writer gives them qualify, and only once readers had time to finish with them.
 */
async function removeUnusedFiles(
  table: IcebergTable,
  { io }: IcebergStore,
  olderThan: number,
  { concurrency, signal }: HistoryOptions,
): Promise<void> {
  if (!io.listFiles) {
    return;
  }
  const used = await usedFiles(table, io.read.bind(io), concurrency, signal);
  const unused: string[] = [];
  for (const [folder, pattern] of [
    ['metadata', /\.avro$/],
    ['data', new RegExp(`^${deleteFilePrefix}`)],
  ] as const) {
    const directory = joinLocation(table.location(), folder);
    for await (const { path, lastModifiedMs } of io.listFiles(directory, signal)) {
      const name = path.slice(path.lastIndexOf('/') + 1);
      if (pattern.test(name) && lastModifiedMs < olderThan && !used.has(name)) {
        unused.push(path);
      }
    }
  }
  await mapConcurrent(unused, concurrency, (path) => io.delete(path));
}

/** Names of the files that snapshots use. Every name holds a UUID, so names are unique. */
async function usedFiles(
  { metadata }: IcebergTable,
  read: (location: string, signal?: AbortSignal) => Promise<Uint8Array>,
  concurrency: number,
  signal: AbortSignal | undefined,
): Promise<Set<string>> {
  const used = new Set<string>();
  const use = (path: string): void => {
    used.add(path.slice(path.lastIndexOf('/') + 1));
  };
  const manifests = new Map<string, ManifestFile>();
  await mapConcurrent(metadata.snapshots ?? [], concurrency, async (snapshot) => {
    const list = snapshot['manifest-list'];
    if (list === undefined) {
      return;
    }
    use(list);
    for (const manifest of readManifestList(await read(list, signal))) {
      use(manifest.path);
      manifests.set(manifest.path, manifest);
    }
  });
  const specs = new Map(
    specsFor(metadata).map((spec) => [spec['spec-id'], { ...spec, fields: spec.fields.map((field) => ({ ...field })) }]),
  );
  const deletes = [...manifests.values()].filter(({ content }) => content === ManifestContent.Deletes);
  await mapConcurrent(deletes, concurrency, async (manifest) => {
    const spec = specs.get(manifest.partitionSpecId);
    if (!spec) {
      return;
    }
    for (const { status, file } of readManifest(await read(manifest.path, signal), manifest, spec)) {
      if (status !== EntryStatus.Deleted) {
        use(file.path);
      }
    }
  });
  return used;
}

const units: Readonly<Record<string, number>> = {
  millisecond: 1,
  second: 1000,
  minute: 60_000,
  hour: 3_600_000,
  day: 86_400_000,
  week: 604_800_000,
};

/** Reads a Delta duration such as `interval 1 week`. */
export function parseInterval(text: string | undefined): number | undefined {
  const parts = [...(text ?? '').trim().toLowerCase().replace(/^interval\s+/, '').matchAll(/(\S+)\s+([a-z]+?)s?(?=\s|$)/g)];
  const total = parts.reduce((sum, [, amount, unit = '']) => sum + Number(amount) * (units[unit] ?? NaN), 0);
  return parts.length > 0 && Number.isFinite(total) && total >= 0 ? total : undefined;
}
