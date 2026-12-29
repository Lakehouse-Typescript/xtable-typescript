import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { openTable } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { openMirrorPair, syncDeltaToIceberg, syncIcebergToDelta } from '../dist/index.js';
import {
  deltaSchema,
  filesBelow,
  newDelta,
  newIceberg,
  numbers,
  rejectsWith,
  rowsOf,
  runCli,
  temporaryFolder,
} from './support/tables.mjs';

for (const sourceFormat of ['DELTA', 'ICEBERG']) {
  test(`${sourceFormat} publishes empty, data and schema revisions independently`, async (context) => {
    const delta = await temporaryFolder(context);
    const forward = sourceFormat === 'DELTA';
    const iceberg = forward ? join(delta, '_iceberg') : delta;
    const sync = () => (forward ? syncDeltaToIceberg(delta) : syncIcebergToDelta(iceberg));
    const open = (options) => openMirrorPair({ delta, iceberg, ...options });
    let table = forward ? await newDelta(delta) : await newIceberg(iceberg);
    await sync();
    const empty = await open();
    assert.equal(empty.pin.icebergSnapshotId, null);
    assert.equal(empty.pin.sourceFormat, sourceFormat);
    assert.equal(empty.pin.deltaVersion, '0');

    table = await table.append([{ id: 9007199254740993n, part: 'eu', text: 'order' }]);
    assert.deepEqual((await open()).pin, empty.pin);
    await assert.rejects(open({ deltaVersion: 1 }), rejectsWith('VERSION_UNAVAILABLE'));
    await sync();
    const first = await open();
    const pin = JSON.parse(JSON.stringify(first.pin));
    assert.equal(Object.isFrozen(first.pin), true);
    assert.equal(pin.deltaVersion, '1');
    assert.equal(typeof pin.icebergSnapshotId, 'string');
    table = forward
      ? await table.addColumns(deltaSchema({ extra: 'integer' }).fields)
      : await table.updateSchema((s) => s.renameColumn('text', 'message'));
    assert.deepEqual((await open()).pin, pin);
    await sync();
    const second = await open();
    assert.equal(second.pin.deltaVersion, '2');
    assert.equal(second.pin.icebergSnapshotId, pin.icebergSnapshotId);
    assert.notEqual(second.pin.icebergSchemaId, pin.icebergSchemaId);
    assert.notEqual(second.pin.icebergMetadataLocation, pin.icebergMetadataLocation);
    if (forward) {
      await table.delete({ where: () => true });
    } else {
      await table.append([{ id: 2n, part: 'us', message: 'new' }]);
    }
    await sync();
    const files = await filesBelow(delta, /./);
    const latest = await open();
    assert.equal(latest.pin.deltaVersion, '3');
    assert.equal((await rowsOf(latest.iceberg)).length, forward ? 0 : 2);
    assert.deepEqual(await rowsOf(latest.iceberg), await rowsOf(latest.delta));
    for (const expected of [empty, first, second]) {
      for (const selector of [
        { deltaVersion: expected.delta.version },
        { pin: JSON.parse(JSON.stringify(expected.pin)) },
      ]) {
        const pair = await open(selector);
        assert.deepEqual(pair.pin, expected.pin);
        assert.deepEqual(await rowsOf(pair.iceberg), await rowsOf(expected.delta));
        assert.deepEqual(await rowsOf(pair.delta), await rowsOf(expected.delta));
        assert.deepEqual(
          pair.iceberg.schema.fields.map((f) => f.name),
          expected.delta.schema.fields.map((f) => f.name),
        );
      }
    }
    assert.deepEqual(await filesBelow(delta, /./), files);
    await assert.rejects(open({ pin, deltaVersion: 1n }), rejectsWith('INVALID_ARGUMENT'));
    await assert.rejects(
      open({ pin: { ...pin, icebergSchemaId: second.pin.icebergSchemaId } }),
      rejectsWith('TARGET_MISMATCH'),
    );
    await assert.rejects(
      open({ pin: { ...pin, icebergMetadataLocation: 'file:///unknown.json' } }),
      rejectsWith('VERSION_UNAVAILABLE'),
    );
    await assert.rejects(open({ pin: { ...pin, deltaTableId: 'other' } }), rejectsWith('TARGET_MISMATCH'));
    await assert.rejects(open({ pin: { ...pin, icebergTableId: 'other' } }), rejectsWith('TARGET_MISMATCH'));
  });
}

test('a retained metadata file can describe an expired snapshot', async (context) => {
  const path = await temporaryFolder(context);
  const options = { delta: path, iceberg: path };
  const first = await (await newIceberg(path)).append(numbers(0, 2));
  await syncIcebergToDelta(path);
  const { pin } = await openMirrorPair(options);
  const second = await first.append(numbers(2, 4));
  await syncIcebergToDelta(path);
  const current = await openMirrorPair(options);
  const changed = await second.updateProperties({ owner: 'sales' });
  assert.deepEqual((await openMirrorPair(options)).pin, current.pin);
  const head = await changed.expireSnapshots({ olderThan: Date.now() + 1, retainLast: 1 });
  assert.ok(head.metadata['metadata-log'].some((m) => m['metadata-file'] === pin.icebergMetadataLocation));
  for (const selector of [{ pin }, { deltaVersion: 0 }]) {
    await assert.rejects(openMirrorPair({ ...options, ...selector }), rejectsWith('VERSION_UNAVAILABLE'));
  }
  assert.deepEqual((await openMirrorPair(options)).pin, current.pin);
});

test('a trimmed metadata log bounds replay even when the snapshot is current', async (context) => {
  const path = await temporaryFolder(context);
  const options = { delta: path, iceberg: path };
  const first = await (
    await newIceberg(path, { properties: { 'write.metadata.previous-versions-max': '1' } })
  ).append(numbers(0, 1));
  await syncIcebergToDelta(path);
  const { pin } = await openMirrorPair(options);
  const second = await first.updateProperties({ owner: 'sales' });
  await second.updateProperties({ owner: 'ops' });
  for (const selector of [{ pin }, { deltaVersion: 0 }, {}]) {
    await assert.rejects(openMirrorPair({ ...options, ...selector }), rejectsWith('VERSION_UNAVAILABLE'));
  }
});

test('a mirror with external appends cannot stand in for the publication', async (context) => {
  const delta = await temporaryFolder(context);
  const iceberg = join(delta, '_iceberg');
  await (await newDelta(delta)).append(numbers(0, 2));
  await syncDeltaToIceberg(delta);
  const { pin } = await openMirrorPair({ delta, iceberg });
  await (await LocalTable.open(iceberg)).append(numbers(2, 3));
  await assert.rejects(openMirrorPair({ delta, iceberg }), rejectsWith('TARGET_CHANGED'));
  assert.deepEqual((await openMirrorPair({ delta, iceberg, pin })).pin, pin);

  const path = await temporaryFolder(context);
  await (await newIceberg(path)).append(numbers(0, 2));
  await syncIcebergToDelta(path);
  await (await openTable(path)).append(numbers(2, 3));
  await assert.rejects(openMirrorPair({ delta: path, iceberg: path }), rejectsWith('TARGET_CHANGED'));
});

test('input validation and cancellation precede opening either table', async () => {
  const open = (options) => openMirrorPair({ delta: 'missing', iceberg: 'missing', ...options });
  for (const deltaVersion of [-1, 0.5, Number.MAX_SAFE_INTEGER + 1, 9223372036854775808n, '1']) {
    await assert.rejects(open({ deltaVersion }), rejectsWith('INVALID_ARGUMENT'));
  }
  for (const pin of [null, {}, { deltaVersion: '01' }]) {
    await assert.rejects(open({ pin }), rejectsWith('INVALID_ARGUMENT'));
  }
  await assert.rejects(open({ signal: AbortSignal.abort() }), { name: 'AbortError' });
});

test('match writes a reusable JSON receipt and accepts it after a later sync', async (context) => {
  const delta = await temporaryFolder(context);
  const iceberg = join(delta, '_iceberg');
  const table = await (await newDelta(delta)).append(numbers(0, 1));
  await syncDeltaToIceberg(delta);
  const args = ['match', delta, iceberg];
  const saved = await runCli([...args, '--delta-version', '1', '--json']);
  assert.equal(saved.code, 0, saved.error);
  const path = join(delta, 'order-pin.json');
  await writeFile(path, saved.out);
  await table.append(numbers(1, 2));
  await syncDeltaToIceberg(delta);
  const replay = await runCli([...args, '--pin', path, '--json']);
  assert.equal(replay.code, 0, replay.error);
  assert.deepEqual(JSON.parse(replay.out), JSON.parse(saved.out));
  assert.match((await runCli(args)).out, /Delta version 2, Iceberg snapshot \d+, schema 0/);
  for (const flags of [['--pin', path, '--delta-version', '1'], ['--delta-version', '1e3'], ['--rebuild']]) {
    assert.notEqual((await runCli([...args, ...flags])).code, 0);
  }
});
