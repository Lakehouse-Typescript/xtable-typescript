import { env } from 'node:process';
import { getIcebergErrorCode } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript/rest';
import { createResolvingFileIO, localFileIO } from 'iceberg-typescript/storage';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import { XTableError } from './errors.js';
import { icebergStore } from './iceberg-store.js';
import type { DeltaLocation, HudiLocation, IcebergCatalogTable } from './types.js';

const s3Package = '@aws-sdk/client-s3';
const s3Location = /^s3:\/\/([^/]+)\/(.+?)\/*$/;

interface S3Settings {
  readonly endpoint?: string;
  readonly region?: string;
  /** Servers with their own endpoint seldom have a host name per bucket. */
  readonly pathStyle: boolean;
}

function s3Settings(): S3Settings {
  const endpoint = env['AWS_ENDPOINT_URL_S3'] ?? env['AWS_ENDPOINT_URL'];
  const region = env['AWS_REGION'] ?? env['AWS_DEFAULT_REGION'];
  return {
    ...(endpoint !== undefined && { endpoint }),
    ...(region !== undefined && { region }),
    pathStyle: endpoint !== undefined,
  };
}

/** Finds a Delta table by local directory, `file:` URL or `s3://` location. */
export async function deltaTable(location: string): Promise<DeltaLocation> {
  const [, bucket, prefix] = s3Location.exec(location) ?? [];
  if (bucket === undefined || prefix === undefined) {
    return location;
  }
  const { S3Storage } = await import('delta-typescript/s3').catch((cause: unknown) => {
    throw new XTableError('INVALID_ARGUMENT', `Install ${s3Package} to use ${location}`, { cause });
  });
  const { pathStyle: forcePathStyle, ...settings } = s3Settings();
  return { storage: new S3Storage({ bucket, prefix, forcePathStyle, ...settings }), location };
}

/** Finds a Hudi Copy-on-Write table locally or in S3. */
export async function hudiTable(location: string): Promise<HudiLocation> {
  if (!s3Location.test(location)) {
    return location;
  }
  const { S3Storage } = await import('hudi-typescript/s3').catch((cause: unknown) => {
    throw new XTableError('UNSUPPORTED_FEATURE', `Install hudi-typescript and ${s3Package} for Hudi on S3`, {
      cause,
    });
  });
  const { pathStyle: forcePathStyle, ...settings } = s3Settings();
  return new S3Storage(location, { forcePathStyle, ...settings });
}

/** Opens local files, and S3 objects when the AWS client is installed. */
async function fileAccess(): Promise<WritableFileIO> {
  const s3 = await s3Access();
  return createResolvingFileIO({ file: localFileIO, ...(s3 && { s3 }) });
}

async function s3Access(): Promise<WritableFileIO | undefined> {
  const { createS3FileIO } = await import('iceberg-typescript/s3');
  try {
    return createS3FileIO(s3Settings());
  } catch (error) {
    if (getIcebergErrorCode(error) === 'UNSUPPORTED_FEATURE') {
      return;
    }
    throw error;
  }
}

/** The Delta table that shares its folder with an Iceberg table of a catalog. */
export async function deltaTableOf(iceberg: IcebergCatalogTable): Promise<DeltaLocation> {
  const store = icebergStore(iceberg);
  const table = await store.load(undefined);
  if (!table) {
    throw new XTableError('TABLE_NOT_FOUND', `No Iceberg table at ${store.name}`);
  }
  return deltaTable(table.metadata.location);
}

export interface CatalogOptions {
  readonly rest: string;
  readonly warehouse: string | undefined;
}

/** Finds an Iceberg table by its dotted name in a REST catalog. */
export async function catalogTable(
  name: string,
  { rest, warehouse }: CatalogOptions,
): Promise<IcebergCatalogTable> {
  const namespace = name.split('.');
  const table = namespace.pop();
  if (!table || namespace.length === 0 || namespace.includes('')) {
    throw new XTableError('INVALID_ARGUMENT', `Expected a name such as sales.orders, received ${name}`);
  }
  const io = await fileAccess();
  const token = env['ICEBERG_REST_TOKEN'];
  const catalog = await RestCatalog.connect(rest, {
    fileIO: () => io,
    ...(token !== undefined && { token }),
    ...(warehouse !== undefined && { warehouse }),
  });
  return { catalog, table: { namespace, name: table }, io };
}
