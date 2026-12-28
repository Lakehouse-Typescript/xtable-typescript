import { readAvro } from 'avro-type';
import type { HudiTable } from 'hudi-typescript';
import { XTableError } from './errors.js';
import { isRecord, JsonNumber, parseExactJson, type JsonRecord } from './json.js';
import type { HudiStorageReader } from './types.js';

const directory = '.hoodie/.schema';

function invalid(): never {
  throw new XTableError('CORRUPT_DATA', 'Invalid Hudi column identity history');
}

function integer(value: unknown): bigint {
  const text = value instanceof JsonNumber ? value.text : value;
  if (typeof text !== 'string' || !/^\d+$/u.test(text)) {
    invalid();
  }
  return BigInt(text);
}

function compare(a: bigint, b: bigint) {
  return Number(a - b);
}

function version(schema: unknown) {
  if (!isRecord(schema) || schema.type !== 'record') {
    invalid();
  }
  return { schema, instant: integer(schema.version_id ?? '0') };
}

function versions(bytes: Uint8Array, until: bigint) {
  let history: unknown;
  try {
    history = parseExactJson(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
  } catch (cause) {
    throw new XTableError('CORRUPT_DATA', 'Cannot read Hudi column identity history', { cause });
  }
  if (!isRecord(history) || !Array.isArray(history.schemas)) {
    invalid();
  }
  const result = history.schemas.map(version).filter(({ instant }) => instant <= until);
  return result.sort((a, b) => compare(a.instant, b.instant));
}

// Hudi keeps the current IDs in commit metadata even when a copy of the table
// omits .schema. The public schema and history() expose only ordinary names.
function commitSchema(bytes: Uint8Array) {
  if (!bytes.length) {
    return;
  }
  try {
    const avro = bytes[0] === 0x4f && bytes[1] === 0x62 && bytes[2] === 0x6a && bytes[3] === 1;
    const record: unknown = avro
      ? readAvro(bytes).records[Symbol.iterator]().next().value
      : parseExactJson(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
    if (!isRecord(record) || !isRecord(record.extraMetadata)) {
      return;
    }
    const { latest_schema: text, schema } = record.extraMetadata;
    return {
      named: typeof text === 'string' && text ? version(parseExactJson(text)) : undefined,
      plain: typeof schema === 'string' && schema.length > 0,
      keepsSchema: ['CLUSTER', 'COMPACT', 'LOG_COMPACT', 'INDEX'].includes(String(record.operationType)),
    };
  } catch (cause) {
    throw new XTableError('CORRUPT_DATA', 'Cannot read Hudi commit schema', { cause });
  }
}

async function activeCommits(table: HudiTable, storage: HudiStorageReader, signal?: AbortSignal) {
  const props = table.properties;
  const modern = table.tableVersion >= 8 || Number(props['hoodie.timeline.layout.version']) >= 2;
  const folder = modern ? '.hoodie/' + (props['hoodie.timeline.path'] || 'timeline') : '.hoodie';
  const commits = new Map<string, string>();
  for (const { name, directory } of await storage.list(folder, signal)) {
    const time =
      /^(\d+)(?:_\d+)?\.(?:commit|deltacommit|replacecommit|clustering|compaction|logcompaction)$/u.exec(
        name,
      )?.[1];
    if (time && !directory) {
      commits.set(time, folder + '/' + name);
    }
  }
  return commits;
}

// A service action can retain an earlier writer's schema. Normally the pinned
// commit itself supplies a plain or evolved schema and is the only read.
async function committedVersion(
  pinned: bigint,
  commits: ReadonlyMap<string, string>,
  storage: HudiStorageReader,
  signal?: AbortSignal,
) {
  const active = [...commits].filter(([time]) => BigInt(time) <= pinned);
  active.sort(([a], [b]) => compare(BigInt(b), BigInt(a)));
  if (!active[0] || BigInt(active[0][0]) !== pinned) {
    throw new XTableError('UNREADABLE_FILE', 'Cannot locate the pinned Hudi commit');
  }
  let fallback;
  for (const [, key] of active) {
    const schema = commitSchema(await storage.read(key, undefined, signal));
    signal?.throwIfAborted();
    if (schema?.keepsSchema) {
      fallback ??= schema.named;
    } else if (schema?.named || schema?.plain) {
      return schema.named;
    }
  }
  return fallback;
}

// Collection entries have their own stable IDs, just like named fields.
function identities(schema: JsonRecord) {
  const byPath = new Map<string, bigint>();
  const byId = new Map<bigint, string>();
  function add(raw: unknown, path: string[], type: unknown) {
    const id = integer(raw);
    const name = JSON.stringify(path);
    if (byPath.has(name) || byId.has(id)) {
      invalid();
    }
    byPath.set(name, id);
    byId.set(id, name);
    visit(type, path);
  }
  function visit(type: unknown, parent: string[]) {
    if (typeof type === 'string') {
      return;
    }
    if (!isRecord(type)) {
      invalid();
    }
    if (type.type === 'record' && Array.isArray(type.fields)) {
      for (const field of type.fields) {
        if (!isRecord(field) || typeof field.name !== 'string') {
          invalid();
        }
        add(field.id, [...parent, field.name], field.type);
      }
    } else if (type.type === 'array') {
      add(type.element_id, [...parent, 'element'], type.element);
    } else if (type.type === 'map') {
      add(type.key_id, [...parent, 'key'], 'string');
      add(type.value_id, [...parent, 'value'], type.value);
    } else {
      invalid();
    }
  }
  visit(schema, []);
  return { byPath, byId };
}

async function latestHistory(table: HudiTable, storage: HudiStorageReader, signal?: AbortSignal) {
  const pinned = integer(table.instant);
  const candidates = (await storage.list(directory, signal)).flatMap(({ name, directory }) => {
    const time = /^(\d+)(?:_\d+)?\.schemacommit$/u.exec(name)?.[1];
    return !directory && time && BigInt(time) <= pinned ? [{ name, time }] : [];
  });
  // Writers stage the history before completing the corresponding table commit.
  candidates.sort((a, b) => compare(BigInt(b.time), BigInt(a.time)) || b.name.localeCompare(a.name));
  let latest = candidates.find(({ time }) => time === table.instant);
  let commits;
  if (!latest) {
    const active = await activeCommits(table, storage, signal);
    commits = active;
    latest = candidates.find(({ time }) => active.has(time));
    if (!latest && candidates.length) {
      const archived = await table.history({ archived: true, ...(signal && { signal }) });
      const completed = new Set(
        archived
          .filter(
            ({ action }) => action === 'commit' || action === 'replacecommit' || action === 'deltacommit',
          )
          .map(({ instant }) => instant),
      );
      latest = candidates.find(({ time }) => completed.has(time));
    }
  }
  let history;
  if (latest) {
    const bytes = await storage.read(directory + '/' + latest.name, undefined, signal);
    signal?.throwIfAborted();
    history = versions(bytes, integer(latest.time));
  }
  const current = history?.at(-1);
  if (current?.instant === pinned) {
    return history;
  }
  const named = await committedVersion(
    pinned,
    commits ?? (await activeCommits(table, storage, signal)),
    storage,
    signal,
  );
  // An older history cannot establish the IDs of files preceding a newer schema.
  // Files written after that version are still usable for a fresh mirror.
  if (named && named.instant !== current?.instant) {
    if (named.instant === 0n || named.instant > pinned) {
      invalid();
    }
    return [named];
  }
  return history;
}

function fileInstant(file: { path: string; instant?: string }) {
  // The fallback reader exposes only the file name, whose final token is the write instant.
  return file.instant ?? /_(\d+)\.parquet$/u.exec(file.path)?.[1];
}

/** A Parquet name mapping can only represent a single Hudi identity at each path. */
export async function checkHudiIdentities(
  table: HudiTable,
  source: string | HudiStorageReader,
  files: readonly { path: string; instant?: string }[],
  previous: string | undefined,
  signal?: AbortSignal,
) {
  if (
    !table.instant ||
    ((previous === undefined || previous === table.instant) &&
      files.every((file) => fileInstant(file) === table.instant))
  ) {
    return;
  }
  const storage =
    typeof source === 'string' ? new (await import('hudi-typescript')).FileStorage(source) : source;
  const history = await latestHistory(table, storage, signal);
  if (!history) {
    return;
  }
  const current = history.at(-1);
  if (!current) {
    invalid();
  }
  const now = identities(current.schema);
  const times = new Set(files.map((file) => integer(fileInstant(file))));
  if (previous !== undefined) {
    times.add(integer(previous || '0'));
  }
  let index = 0;
  let checked = -1;
  for (const time of [...times].sort(compare)) {
    let next = history[index + 1];
    while (next && next.instant <= time) {
      index++;
      next = history[index + 1];
    }
    const version = history[index];
    if (!version || version.instant > time) {
      throw new XTableError(
        'UNSUPPORTED_FEATURE',
        'Hudi column history does not cover an earlier file or mirror. Restore the history or rewrite the affected files and choose a fresh mirror.',
      );
    }
    if (index === checked || version === current) {
      continue;
    }
    checked = index;
    for (const [path, id] of identities(version.schema).byPath) {
      const sameName = now.byPath.get(path);
      const sameId = now.byId.get(id);
      if ((sameName !== undefined && sameName !== id) || (sameId !== undefined && sameId !== path)) {
        throw new XTableError(
          'UNSUPPORTED_FEATURE',
          `Hudi renamed or reused column ${path}. Rewrite the affected files with the current schema and choose a fresh mirror.`,
        );
      }
    }
  }
}
