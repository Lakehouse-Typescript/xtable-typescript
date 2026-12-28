import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { assertSameRows, newDelta, newIceberg, numbers, runCli, temporaryFolder } from './support/tables.mjs';

test('syncs local tables in both directions', async (context) => {
  const root = await temporaryFolder(context);
  const delta = join(root, 'delta');
  let table = await newDelta(delta);
  table = await table.append(numbers(0, 10));
  const plan = await runCli(['delta-to-iceberg', delta, '--dry-run']);
  assert.deepEqual(plan, { code: 0, out: 'Dry run: Created, 1 file added\n', error: '' });
  assert.equal((await runCli(['delta-to-iceberg', delta])).out, 'Created, 1 file added\n');
  await table.delete({ where: (row) => row.id < 3n });
  assert.equal(
    (await runCli(['delta-to-iceberg', delta])).out,
    'Updated, 0 files added, deleted rows changed in 1 file\n',
  );
  await assertSameRows(delta, join(delta, '_iceberg'), 7);

  const report = JSON.parse((await runCli(['delta-to-iceberg', delta, '--json'])).out);
  assert.deepEqual([report.status, report.sourceVersion, report.formatVersion], ['up-to-date', '2', 3]);

  const iceberg = join(root, 'iceberg');
  await (await newIceberg(iceberg)).append(numbers(0, 5));
  assert.equal((await runCli(['iceberg-to-delta', iceberg])).out, 'Created, 1 file added\n');
  await assertSameRows(iceberg, iceberg, 5);
});

test('prints help and version', async () => {
  const { version } = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'));
  assert.deepEqual(await runCli(['--version']), { code: 0, out: `${version}\n`, error: '' });
  assert.match((await runCli(['--help'])).out, /^Usage: xtable delta-to-iceberg/);
});

test('explains mistakes with an exit code of 1', async (context) => {
  const folder = await temporaryFolder(context);
  const mistakes = [
    [[], /^INVALID_ARGUMENT: Pass a command and one table/],
    [['copy', folder], /^INVALID_ARGUMENT: Pass a command/],
    [['delta-to-iceberg', folder, 'extra'], /^INVALID_ARGUMENT/],
    [['delta-to-iceberg', folder, '--unknown'], /^INVALID_ARGUMENT: .*--unknown/],
    [['delta-to-iceberg', folder, '--format-version', '4'], /must be 2 or 3/],
    [['iceberg-to-delta', folder, '--format-version', '2'], /belongs to delta-to-iceberg/],
    [['hudi-to-iceberg', 's3://lake/sales/orders'], /catalog target/],
    [['hudi-to-iceberg', folder, '--warehouse', 'sales'], /--rest/],
    [['hudi-to-iceberg', folder, '--rebuild'], /Iceberg v2/],
    [['delta-to-iceberg', join(folder, 'none')], /^TABLE_NOT_FOUND/],
  ];
  await Promise.all(
    mistakes.map(async ([args, message]) => {
      const { code, out, error } = await runCli(args);
      assert.deepEqual([code, out], [1, ''], error);
      assert.match(error, message);
    }),
  );
});
