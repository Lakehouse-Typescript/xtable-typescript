import { execFile } from 'node:child_process';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import process from 'node:process';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';
import { createTable, openTable } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';

/** Makes a folder that goes away with the test. */
export async function temporaryFolder(context) {
  const folder = await mkdtemp(join(tmpdir(), 'xtable-'));
  context.after(() => rm(folder, { recursive: true, force: true }));
  return folder;
}

export function deltaSchema(columns) {
  return {
    type: 'struct',
    fields: Object.entries(columns).map(([name, type]) => ({ name, type, nullable: true, metadata: {} })),
  };
}

export function icebergSchema(columns) {
  return {
    type: 'struct',
    'schema-id': 0,
    fields: Object.entries(columns).map(([name, type], index) => ({
      id: index + 1,
      name,
      type,
      required: false,
    })),
  };
}

export function numbers(from, to) {
  return Array.from({ length: to - from }, (_, index) => {
    const id = from + index;
    return { id: BigInt(id), part: `p${id % 3}`, text: `row ${id}` };
  });
}

export const deltaColumns = { id: 'long', part: 'string', text: 'string' };
export const icebergColumns = { id: 'long', part: 'string', text: 'string' };

export function newDelta(folder, options = {}) {
  return createTable(folder, deltaSchema(deltaColumns), { deletionVectors: true, ...options });
}

export function newIceberg(folder, { properties, ...options } = {}) {
  return LocalTable.create(folder, icebergSchema(icebergColumns), {
    formatVersion: 3,
    properties: { 'write.delete.mode': 'merge-on-read', ...properties },
    ...options,
  });
}

function comparable(row) {
  return JSON.stringify(row, (_key, value) => {
    if (typeof value === 'bigint') {
      return `${value}n`;
    }
    if (value instanceof Uint8Array) {
      return Buffer.from(value).toString('hex');
    }
    if (value instanceof Map) {
      return [...value];
    }
    return Object.is(value, -0) ? 0 : value;
  });
}

export async function rowsOf(table) {
  const dates = table.schema.fields.filter(({ type }) => type === 'date').map(({ name }) => name);
  const rows = [];
  for await (const row of table.scan()) {
    for (const name of dates) {
      // Iceberg rows hold days since 1970.
      if (typeof row[name] === 'number') {
        row[name] = new Date(row[name] * 86_400_000).toISOString().slice(0, 10);
      }
    }
    rows.push(comparable(row));
  }
  return rows.sort();
}

/** Reads both tables with their own library and expects the same rows. */
export async function assertSameRows(deltaFolder, icebergFolder, expected) {
  const [delta, iceberg] = await Promise.all([
    openTable(deltaFolder).then(rowsOf),
    LocalTable.open(icebergFolder).then(rowsOf),
  ]);
  assert.deepEqual(iceberg, delta);
  if (expected !== undefined) {
    assert.equal(delta.length, expected);
  }
}

export function rejectsWith(code, message) {
  return (error) => {
    assert.equal(error.name, 'XTableError', error.stack);
    assert.equal(error.code, code, error.message);
    if (message) {
      assert.match(error.message, message);
    }
    return true;
  };
}

export async function filesBelow(folder, pattern) {
  const names = await readdir(folder, { recursive: true });
  return names.filter((name) => pattern.test(name)).sort();
}

const cli = fileURLToPath(new URL('../../dist/cli.js', import.meta.url));

/** Runs the command and collects what it prints. */
export function runCli(args) {
  return new Promise((resolve) => {
    execFile(process.execPath, ['--no-warnings', cli, ...args], (failure, out, error) => {
      resolve({ code: failure?.code ?? 0, out, error });
    });
  });
}
