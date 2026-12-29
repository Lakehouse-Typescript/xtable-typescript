import { basename } from 'node:path/posix';
import { getDeltaErrorCode } from 'delta-typescript';
import type { DeltaTable } from 'delta-typescript';
import { vectorPath } from '../binary.js';
import { mapConcurrent } from '../concurrency.js';
import type { DeltaStore } from '../delta-store.js';
import { XTableError, errorMessage } from '../errors.js';
import { retentionMillis } from '../intervals.js';
import { isRecord } from '../json.js';
import { vectorFolder } from './deletes.js';
import type { ReadOptions } from './files.js';
import { commitKey } from './target.js';

const checkpointInterval = 10n;
const day = 86_400_000;
const vectorFile = /^deletion_vector_[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}\.bin$/i;

/** Check for a classic or UUID checkpoint left by a previous attempt. */
async function hasCheckpoint({ storage }: DeltaStore, version: bigint): Promise<boolean> {
  const prefix = `${String(version).padStart(20, '0')}.checkpoint.`;
  const entries = await (storage.listFrom?.('_delta_log', prefix) ?? storage.list('_delta_log'));
  const uuid = /^[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}\.(?:json|parquet)$/i;
  return entries.some(
    ({ name }) =>
      name === prefix + 'parquet' || (name.startsWith(prefix) && uuid.test(name.slice(prefix.length))),
  );
}

/**
 * Writes a checkpoint every few versions and removes what expired from the log. The sync is already
 * published, so a failure becomes a warning.
 */
export async function maintainLog(
  target: DeltaStore,
  version: bigint,
  options: ReadOptions,
  existing?: DeltaTable,
): Promise<string[]> {
  if (version === 0n || version % checkpointInterval !== 0n) {
    return [];
  }
  let phase = 'The checkpoint';
  try {
    // The log commit may have survived an interruption before checkpointing.
    if (existing && (await hasCheckpoint(target, version))) {
      return [];
    }
    options.signal?.throwIfAborted();
    const table = existing ?? (await target.open());
    await table.checkpoint();
    if (target.storage.remove && target.storage.stat) {
      phase = 'Log cleanup';
      const retention = retentionMillis(table.metadata.configuration, 'delta.logRetentionDuration');
      await table.metadataCleanup();
      phase = 'Deletion vector cleanup';
      await removeUnusedVectors(target, table, retention, options);
    }
    return [];
  } catch (error) {
    options.signal?.throwIfAborted();
    return [`${phase} after version ${version} failed: ${errorMessage(error)}`];
  }
}

/** Deletes vector files that no version in the log retention period uses. */
async function removeUnusedVectors(
  target: DeltaStore,
  table: DeltaTable,
  retention: number,
  options: ReadOptions,
): Promise<void> {
  const { storage } = target;
  // Delta rounds the log cleanup cutoff down to the start of the UTC day.
  const oldest = Math.floor((Date.now() - retention) / day) * day;
  const entries = await (storage.listWithModificationTimes?.(vectorFolder) ?? storage.list(vectorFolder));
  const candidates = new Set<string>();
  for (const { name, modifiedAt = Infinity } of entries) {
    // Give an in-flight sync a day to publish its vectors.
    if (vectorFile.test(name) && modifiedAt < oldest - day) {
      candidates.add(name);
    }
  }
  protectSnapshot(candidates, table);
  if (!candidates.size) {
    return;
  }
  let anchor: DeltaTable;
  try {
    anchor = await table.atTimestamp(oldest);
  } catch (error) {
    if (getDeltaErrorCode(error) === 'VERSION_ERROR') {
      return;
    }
    throw error;
  }
  protectSnapshot(candidates, anchor);
  // A restored file can predate its first commit. Check each intervening add once
  // before removing anything, even when neither endpoint refers to the vector.
  for (let version = anchor.version + 1n; version < table.version && candidates.size; version++) {
    options.signal?.throwIfAborted();
    const bytes = await storage.read(commitKey(version), undefined, options.signal);
    protectCommit(candidates, bytes);
  }
  await mapConcurrent([...candidates], options.concurrency, async (name) => {
    options.signal?.throwIfAborted();
    await storage.remove?.(`${vectorFolder}/${name}`);
  });
}

function protectSnapshot(candidates: Set<string>, table: DeltaTable): void {
  for (const file of table.files()) {
    protectVector(candidates, file.deletionVector);
  }
}

function protectCommit(candidates: Set<string>, bytes: Uint8Array): void {
  const text = new TextDecoder('utf8', { fatal: true }).decode(bytes);
  for (const line of text.split('\n')) {
    if (line.trim() === '') {
      continue;
    }
    const action: unknown = JSON.parse(line);
    if (!isRecord(action) || ('add' in action && !isRecord(action.add))) {
      throw new XTableError('CORRUPT_DATA', 'Invalid action in the retained Delta log');
    }
    if (isRecord(action.add)) {
      protectVector(candidates, action.add.deletionVector);
    }
  }
}

function protectVector(candidates: Set<string>, vector: unknown): void {
  if (vector == null) {
    return;
  }
  if (!isRecord(vector) || typeof vector.pathOrInlineDv !== 'string') {
    throw new XTableError('CORRUPT_DATA', 'Invalid deletion vector in the retained Delta log');
  }
  const { storageType, pathOrInlineDv } = vector;
  if (storageType === 'u') {
    candidates.delete(basename(vectorPath(pathOrInlineDv)));
  } else if (storageType === 'p') {
    candidates.delete(basename(decodeURIComponent(pathOrInlineDv)));
  } else if (storageType !== 'i') {
    throw new XTableError(
      'UNSUPPORTED_FEATURE',
      'Unknown deletion vector storage type in the retained Delta log',
    );
  }
}
