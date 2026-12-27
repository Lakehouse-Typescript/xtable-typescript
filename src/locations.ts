import { realpath } from 'node:fs/promises';
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { XTableError } from './errors.js';

const scheme = /^[a-z][a-z\d+.-]*:/i;

// URL readers strip query strings and fragments. Escaping the delimiter
// would instead name a different file for readers that keep escapes literal.
function checkLocalPath(path: string): void {
  if (/[?#\t\r\n]/.test(path)) {
    throw new XTableError(
      'INVALID_ARGUMENT',
      `Use a local path without #, ?, tabs or line breaks for an interoperable mirror: ${path}`,
    );
  }
}

/**
 * Writes a local path as an Iceberg location. Engines disagree on percent escapes in `file:///`
 * URLs, so a path that needs escaping keeps its plain spelling behind a bare `file:`.
 */
export function localLocation(path: string): string {
  checkLocalPath(path);
  const plain = sep === '\\' ? `/${path.replaceAll('\\', '/')}` : path;
  const url = pathToFileURL(path);
  return url.host || url.pathname === plain ? url.href : `file:${plain}`;
}

/** Resolves a directory argument: a plain path or a `file:` URL. */
export function localDirectory(location: string | URL): string {
  const text = String(location);
  // A one-letter scheme is a Windows drive.
  if (!scheme.test(text) || /^[a-z]:[\\/]/i.test(text)) {
    return resolve(text);
  }
  if (!/^file:/i.test(text)) {
    throw new XTableError(
      'INVALID_ARGUMENT',
      `Object storage needs a storage adapter or a catalog, received ${text}`,
    );
  }
  checkLocalPath(text);
  return resolve(fileURLToPath(text));
}

// Resolve existing ancestors, including symlinks, before creating a new mirror.
export async function resolvedDirectory(path: string): Promise<string> {
  try {
    return await realpath(path);
  } catch (error) {
    if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT') || dirname(path) === path) {
      throw error;
    }
    return join(await resolvedDirectory(dirname(path)), basename(path));
  }
}

export function hasScheme(path: string): boolean {
  return scheme.test(path);
}

/** Decodes a path from the Delta log, which stores paths as URIs. */
export function decodeDeltaPath(path: string): string {
  try {
    return decodeURIComponent(path);
  } catch (cause) {
    throw new XTableError('CORRUPT_DATA', `Invalid Delta data path: ${path}`, { cause });
  }
}

export function encodeDeltaPath(key: string): string {
  return key
    .split('/')
    .map((part) => encodeURIComponent(part).replaceAll('%3D', '='))
    .join('/');
}

/**
 * Local paths that an Iceberg location can mean, most likely first. Hadoop reads the percent signs
 * of a `file:///` location literally and other writers escape them. Empty for object storage.
 */
export function localPaths(location: string): readonly string[] {
  if (isAbsolute(location)) {
    return [location];
  }
  if (!/^file:/i.test(location)) {
    return [];
  }
  const literal = location.replace(/^file:(?:\/\/(?:localhost)?(?=\/))?/i, '');
  const path = sep === '\\' ? literal.replace(/^\/(?=[a-z]:)/i, '').replaceAll('/', sep) : literal;
  if (/^file:\/(?!\/)/i.test(location) || !location.includes('%')) {
    return [path];
  }
  return [fileURLToPath(location), path];
}

/** Identifies an object, whichever name of the same storage the URI starts with. */
export function storageKey(uri: string): string {
  return uri.replace(/^s3[an]?:\/\//i, 's3://').replace(/\/+$/, '');
}

/** Turns an absolute URI from the Delta log into an Iceberg location. */
export function externalLocation(uri: string): string {
  if (/^file:/i.test(uri)) {
    checkLocalPath(uri);
    return localLocation(fileURLToPath(uri.replace(/^file:\/(?!\/)/i, 'file:///')));
  }
  return decodeDeltaPath(uri);
}

/** Path from `root` to `path`, or undefined when `path` is outside of `root`. */
export function pathWithin(root: string, path: string): string | undefined {
  const inner = relative(root, path);
  return isAbsolute(inner) || inner === '..' || inner.startsWith(`..${sep}`) ? undefined : inner;
}

export function joinLocation(base: string, name: string): string {
  return `${base.replace(/\/+$/, '')}/${name}`;
}
