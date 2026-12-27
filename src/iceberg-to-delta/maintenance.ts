import { basename } from 'node:path/posix';
import { getDeltaErrorCode } from 'delta-typescript';
import type { DeltaTable } from 'delta-typescript';
import { vectorPath } from '../binary.js';
import { mapConcurrent } from '../concurrency.js';
import type { DeltaStore } from '../delta-store.js';
import { errorMessage } from '../errors.js';
import { parseInterval } from '../intervals.js';
import { vectorFolder } from './deletes.js';
import type { ReadOptions } from './files.js';

const checkpointInterval = 10n;
const day = 86_400_000;
const defaultLogRetention = 30 * day;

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
  try {
    // The log commit may have survived an interruption before checkpointing.
    if (existing && (await hasCheckpoint(target, version))) {
      return [];
    }
    options.signal?.throwIfAborted();
    const table = existing ?? (await target.open());
    await table.checkpoint();
    if (target.storage.remove && target.storage.stat) {
      await table.metadataCleanup();
      await removeUnusedVectors(target, table, options);
    }
    return [];
  } catch (error) {
    options.signal?.throwIfAborted();
    return [`The checkpoint after version ${version} failed: ${errorMessage(error)}`];
  }
}

/** Deletes vector files that no version in the log retention period uses. */
async function removeUnusedVectors(
  target: DeltaStore,
  table: DeltaTable,
  options: ReadOptions,
): Promise<void> {
  const { storage } = target;
  const retention =
    parseInterval(table.metadata.configuration['delta.logRetentionDuration']) ?? defaultLogRetention;
  const oldest = Date.now() - retention;
  const entries = await (storage.listWithModificationTimes?.(vectorFolder) ?? storage.list(vectorFolder));
  const used = vectorNames(table);
  const unused = entries.filter(
    // A sync writes its vectors shortly before the version that uses them.
    ({ name, modifiedAt = Infinity }) => !used.has(name) && modifiedAt < oldest - day,
  );
  if (unused.length === 0) {
    return;
  }
  const usedBefore = await namesAt(table, oldest);
  const expired = usedBefore ? unused.filter(({ name }) => !usedBefore.has(name)) : [];
  await mapConcurrent(
    expired,
    options.concurrency,
    ({ name }) => storage.remove?.(`${vectorFolder}/${name}`) ?? Promise.resolve(),
  );
}

async function namesAt(table: DeltaTable, timestamp: number): Promise<ReadonlySet<string> | undefined> {
  try {
    return vectorNames(await table.atTimestamp(timestamp));
  } catch (error) {
    if (getDeltaErrorCode(error) === 'VERSION_ERROR') {
      return;
    }
    throw error;
  }
}

function vectorNames(table: DeltaTable): ReadonlySet<string> {
  return new Set(
    table
      .files()
      .flatMap(({ deletionVector }) =>
        deletionVector ? [basename(vectorPath(deletionVector.pathOrInlineDv))] : [],
      ),
  );
}
