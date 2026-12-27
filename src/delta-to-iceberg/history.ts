import { EntryStatus, ManifestContent, readManifest, readManifestList } from 'iceberg-typescript/manifests';
import type { ManifestFile } from 'iceberg-typescript/manifests';
import { indexSchema, schemaFor, specsFor } from 'iceberg-typescript/metadata';
import type { IcebergTable } from 'iceberg-typescript/table';
import { mapConcurrent } from '../concurrency.js';
import { dataFolder, metadataFolder } from '../iceberg-store.js';
import type { IcebergStore } from '../iceberg-store.js';
import { mappedNames, readNameMapping } from '../name-mapping.js';
import { deleteFilePrefix } from './deletes.js';

const day = 86_400_000;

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
  const cutoff = expirationCutoff(table, now - options.retentionMs);
  if (cutoff === undefined) {
    return table;
  }
  const trimmed = await store.expire(table, cutoff, options.signal);
  // Another sync may still be writing files that no snapshot uses yet.
  await removeUnusedFiles(trimmed, store, now - Math.max(options.retentionMs, day), options);
  return trimmed;
}

/** Check each schema once, even when thousands of snapshots share it. */
function expirationCutoff({ metadata }: IcebergTable, cutoff: number): number | undefined {
  const latest = new Map<number | undefined, number>();
  let oldest = Infinity;
  for (const snapshot of metadata.snapshots ?? []) {
    if (snapshot['snapshot-id'] === metadata['current-snapshot-id']) {
      continue;
    }
    const time = Number(snapshot['timestamp-ms']);
    oldest = Math.min(oldest, time);
    const id = snapshot['schema-id'] ?? metadata['current-schema-id'];
    if (time >= cutoff && time > (latest.get(id) ?? -Infinity)) {
      latest.set(id, time);
    }
  }
  if (latest.size === 0) {
    return oldest < cutoff ? cutoff : undefined;
  }
  const names = mappedNames(readNameMapping(metadata.properties ?? {}));
  for (const [id, time] of latest) {
    // Expire through the last snapshot whose columns lost their storage names.
    if ([...indexSchema(schemaFor(metadata, id)).keys()].some((field) => !names.has(field))) {
      cutoff = Math.max(cutoff, time + 1);
    }
  }
  return oldest < cutoff ? cutoff : undefined;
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
    [metadataFolder(table), /\.avro$/],
    [dataFolder(table), new RegExp(`^${deleteFilePrefix}`)],
  ] as const) {
    for await (const { path, lastModifiedMs } of io.listFiles(folder, signal)) {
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
    specsFor(metadata).map((spec) => [
      spec['spec-id'],
      { ...spec, fields: spec.fields.map((field) => ({ ...field })) },
    ]),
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
