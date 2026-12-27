import { link, mkdir, mkdtemp, open, rename, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { platform } from 'node:process';
import { gzipSync } from 'node:zlib';
import { stringifyIcebergJson } from 'iceberg-typescript/metadata';
import { localFileIO } from 'iceberg-typescript/storage';
import { IcebergTable, type LocalTable } from 'iceberg-typescript/table';
import { XTableError } from './errors.js';
import { localLocation } from './locations.js';

/** Publish one complete version while existing readers keep their previous snapshot. */
export async function publishLocal(
  directory: string,
  previous: LocalTable | undefined,
  prepare: (stage: string) => Promise<IcebergTable>,
  signal?: AbortSignal,
): Promise<IcebergTable> {
  signal?.throwIfAborted();
  const metadata = join(directory, 'metadata');
  await mkdir(metadata, { recursive: true });
  const stage = await mkdtemp(join(metadata, '.xtable-'));
  try {
    // Only the draft's own version history contains private paths. Its manifests
    // and delete files already use the final location.
    const complete = await prepare(stage);
    const json = stringifyIcebergJson({ ...complete.metadata, 'metadata-log': [] });
    const version = (previous?.metadataVersion ?? 0) + 1;
    const gzip = previous?.properties()['write.metadata.compression-codec']?.toLowerCase() === 'gzip';
    const destination = join(metadata, `v${version}${gzip ? '.gz' : ''}.metadata.json`);
    const published = IcebergTable.fromMetadataJson(json, localLocation(destination), localFileIO);
    const staged = join(stage, 'complete.json');
    const file = await open(staged, 'wx');
    try {
      await file.writeFile(gzip ? gzipSync(json) : json);
      await file.sync();
    } finally {
      await file.close();
    }
    signal?.throwIfAborted();
    // A competing writer can claim this version first. Linking never overwrites it.
    try {
      await link(staged, destination);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'EEXIST') {
        throw new XTableError('COMMIT_CONFLICT', `${directory} changed during the sync`, { cause: error });
      }
      throw error;
    }
    if (platform !== 'win32') {
      const handle = await open(metadata, 'r');
      try {
        await handle.sync();
      } finally {
        await handle.close();
      }
    }
    // Readers can discover later versions by scanning forward from an older hint.
    const hint = join(stage, 'hint');
    await writeFile(hint, String(version))
      .then(() => rename(hint, join(metadata, 'version-hint.text')))
      .catch(() => {});
    return published;
  } finally {
    await rm(stage, { recursive: true, force: true }).catch(() => {});
  }
}
