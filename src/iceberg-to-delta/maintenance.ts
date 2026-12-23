import { basename } from 'node:path/posix';
import { getDeltaErrorCode } from 'delta-typescript';
import type { DeltaTable } from 'delta-typescript';
import { vectorPath } from '../binary.js';
import { mapConcurrent } from '../concurrency.js';
import type { DeltaStore } from '../delta-store.js';
import { parseInterval } from '../intervals.js';
import { vectorFolder } from './deletes.js';
import type { ReadOptions } from './files.js';

const checkpointInterval = 10n;
const day = 86_400_000;
const defaultLogRetention = 30 * day;

/**
 * Writes a checkpoint every few versions and removes what expired from the log. The sync is already
 * published, so a failure becomes a warning.
 */
export async function maintainLog(
  target: DeltaStore,
  version: bigint,
  options: ReadOptions,
): Promise<string[]> {
  if (version === 0n || version % checkpointInterval !== 0n) {
    return [];
  }
  try {
    const table = await target.open();
    await table.checkpoint();
    if (target.storage.remove && target.storage.stat) {
      await table.metadataCleanup();
      await removeUnusedVectors(target, table, options);
    }
    return [];
  } catch (error) {
    options.signal?.throwIfAborted();
    return [
      `The checkpoint after version ${version} failed: ${error instanceof Error ? error.message : String(error)}`,
    ];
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
