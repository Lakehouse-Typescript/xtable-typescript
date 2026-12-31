import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import process from 'node:process';
import { fileURLToPath } from 'node:url';
import { createTable, s } from 'hudi-typescript';
import { deltaSchema, newDelta, newIceberg, numbers } from '../test/support/tables.mjs';

const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
const interrupt = new URL('interop/interrupt.mjs', import.meta.url).href;
const reader = fileURLToPath(new URL('interop/read.py', import.meta.url));
const python = process.env.PYTHON ?? 'python3';

function run(command, args, fault) {
  const result = spawnSync(command, args, {
    env: { ...process.env, XTABLE_INTERRUPT: fault ?? '' },
    encoding: 'utf8',
  });
  if (result.error) {
    throw result.error;
  }
  assert.equal(result.status, fault ? 86 : 0, result.stderr || result.stdout || result.signal);
  if (!fault) {
    return JSON.parse(result.stdout);
  }
}

function sync(args, fault) {
  return run(process.execPath, [...(fault ? ['--import', interrupt] : []), cli, ...args, '--json'], fault);
}

function check(kind, path, version, expected, formatVersion) {
  const actual = run(python, [reader, kind, path]);
  const rows = expected.map((row) => ({ ...row, id: String(row.id) }));
  assert.deepEqual(actual, { version, rows, formatVersion: formatVersion ?? null });
}

const initial = numbers(1, 4);
const extra = { id: 9007199254740993n, part: 'p1', text: 'new', quantity: 42 };
const retained = [initial[0], initial[2]].map((row) => ({ ...row, quantity: null }));

async function fromDelta(path, formatVersion) {
  const args = ['delta-to-iceberg', path, '--format-version', String(formatVersion)];
  let table = await (await newDelta(path)).append(initial);
  assert.equal(sync(args).status, 'created');
  table = await table.delete({ where: (row) => row.id === 2n });
  table = await table.addColumns(deltaSchema({ quantity: 'integer' }).fields);
  table = await table.append([extra]);
  sync([...args, '--rebuild'], 'iceberg');
  check('iceberg', path, 1, initial, formatVersion);
  assert.equal(sync([...args, '--rebuild']).formatVersion, formatVersion);
  check('iceberg', path, 2, [...retained, extra], formatVersion);
  await table.delete({ where: (row) => row.id === 1n });
  sync(args, 'iceberg');
  check('iceberg', path, 2, [...retained, extra], formatVersion);
  assert.equal(sync(args).status, 'updated');
  assert.equal(sync(args).status, 'up-to-date');
  check('iceberg', path, 3, [retained[1], extra], formatVersion);
  console.log(`PyIceberg verified v${formatVersion} across interrupted rebuild and incremental sync`);
}

async function largePositionDeletes(path) {
  const args = ['delta-to-iceberg', path, '--format-version', '2'];
  const rows = numbers(0, 70_000);
  const table = await (await newDelta(path)).append(rows, { maxRowsPerFile: rows.length });
  assert.equal(sync(args).filesAdded, 1);
  const keep = new Set([0n, 65_536n, 65_538n, 69_999n]);
  await table.delete({ where: (row) => !keep.has(row.id) });
  assert.equal(sync(args).deletesUpdated, 1);
  check(
    'iceberg',
    path,
    2,
    rows.filter((row) => keep.has(row.id)),
    2,
  );
  console.log('PyIceberg verified v2 position deletes across Parquet row groups');
}

async function fromIceberg(path, formatVersion) {
  const args = ['iceberg-to-delta', path];
  let table = await (await newIceberg(path, { formatVersion })).append(initial);
  assert.equal(sync(args).status, 'created');
  table = await table.deleteWhere({ column: 'id', op: 'eq', value: 2n });
  table = await table.updateSchema((schema) => schema.addColumn('quantity', 'int'));
  await table.append([extra]);
  sync(args, 'before-log');
  check('delta', path, 0, initial);
  sync(args, 'after-log');
  check('delta', path, 1, [...retained, extra]);
  const retry = sync(args);
  assert.deepEqual([retry.status, retry.version], ['up-to-date', '1']);
  console.log(`delta-rs verified Iceberg v${formatVersion} deletes across both interruptions`);
}

async function fromHudi(path) {
  const args = ['hudi-to-iceberg', path];
  const schema = s.struct({ id: s.long(), part: s.string(), text: s.string() });
  let table = await createTable(path, schema, {
    type: 'copy-on-write',
    recordKey: 'id',
    partitionBy: 'part',
  });
  table = await table.upsert(initial);
  sync(args, 'iceberg');
  assert.equal(sync([...args, '--dry-run']).targetState, 'missing');
  assert.equal(sync(args).status, 'created');
  const updated = { ...initial[0], text: 'updated' };
  table = await table.upsert([updated]);
  table = await table.delete({ where: 'id = 2' });
  sync(args, 'iceberg');
  check('iceberg', path, 1, initial, 2);
  assert.equal(sync(args).status, 'updated');
  assert.equal(sync(args).status, 'up-to-date');
  check('iceberg', path, 2, [updated, initial[2]], 2);
  table = await table.addColumns({ quantity: s.integer().nullable() }, { position: { after: 'id' } });
  await table.append([extra]);
  assert.equal(sync([...args, '--dry-run']).schemaChanged, true);
  sync(args, 'iceberg');
  check('iceberg', path, 2, [updated, initial[2]], 2);
  assert.equal(sync(args).schemaChanged, true);
  assert.equal(sync(args).status, 'up-to-date');
  check('iceberg', path, 3, [{ ...updated, quantity: null }, retained[1], extra], 2);
  console.log(
    'PyIceberg verified Hudi identity partitions, upserts, deletes and nullable additions across interruptions',
  );
}

async function nestedHudi(path) {
  const schema = s.struct({
    id: s.long(),
    part: s.string(),
    customer: s.struct({ name: s.string(), tags: s.array(s.string().nullable()) }),
    counts: s.map(s.integer().nullable()),
  });
  const table = await createTable(path, schema, {
    type: 'copy-on-write',
    recordKey: 'id',
    partitionBy: 'part',
  });
  const row = { id: 9007199254740993n, part: 'p1', customer: { name: 'Ada', tags: ['new', null] } };
  const first = await table.append([{ ...row, counts: { a: 1, b: null } }]);
  const args = ['hudi-to-iceberg', path];
  const original = {
    ...row,
    counts: [
      ['a', 1],
      ['b', null],
    ],
  };
  assert.equal(sync(args).status, 'created');
  check('iceberg', path, 1, [original], 2);
  const evolved = await first.addColumns({ 'customer.city': s.string().nullable() });
  const next = { id: row.id + 1n, part: 'p2', customer: { name: 'Sam', tags: [], city: 'Berlin' } };
  await evolved.append([{ ...next, counts: {} }]);
  sync(args, 'iceberg');
  check('iceberg', path, 1, [original], 2);
  assert.equal(sync(args).schemaChanged, true);
  check(
    'iceberg',
    path,
    2,
    [
      { ...original, customer: { ...row.customer, city: null } },
      { ...next, counts: [] },
    ],
    2,
  );
  assert.equal(sync(args).status, 'up-to-date');
  console.log('PyIceberg verified nested Hudi values and nullable evolution across an interrupted sync');
}

const root = await mkdtemp(join(tmpdir(), 'xtable-interop-'));
try {
  for (const version of [2, 3]) {
    await fromDelta(join(root, `delta-v${version}`), version);
    await fromIceberg(join(root, `iceberg-v${version}`), version);
  }
  await largePositionDeletes(join(root, 'large-position-deletes'));
  await fromHudi(join(root, 'hudi'));
  await nestedHudi(join(root, 'nested'));
} finally {
  await rm(root, { recursive: true, force: true });
}
