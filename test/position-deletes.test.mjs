import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { test } from 'node:test';
import { openTable } from 'delta-typescript';
import { FileContent } from 'iceberg-typescript/manifests';
import { encodeParquet } from 'iceberg-typescript/parquet';
import { decodeDeletionVector } from 'iceberg-typescript/puffin';
import { localFileIO } from 'iceberg-typescript/storage';
import { readDeletedRows } from '../dist/iceberg-to-delta/deletes.js';
import { syncIcebergToDelta } from '../dist/index.js';
import { assertSameRows, filesBelow, newIceberg, numbers, temporaryFolder } from './support/tables.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 2147483546, name: 'file_path', required: true, type: 'string' },
    { id: 2147483545, name: 'pos', required: true, type: 'long' },
  ],
};

function positions(path, rows) {
  const bytes = encodeParquet(
    schema,
    rows.map(([file_path, pos]) => ({ file_path, pos })),
    {},
    true,
  );
  const file = {
    format: 'PARQUET',
    content: FileContent.PositionDeletes,
    path,
    fileSize: BigInt(bytes.length),
    recordCount: BigInt(rows.length),
  };
  return { file, bytes };
}

function task(path, recordCount, ...deletes) {
  return { file: { path, recordCount }, deletes: deletes.map(({ file }) => ({ file })) };
}

const noScan = { scanColumns: () => assert.fail('unexpected data scan') };

for (const format of ['parquet', 'avro', 'orc']) {
  test(`a shared ${format} delete file is read once across data files, even with a row payload`, async (t) => {
    const path = await temporaryFolder(t);
    let table = await newIceberg(path, { formatVersion: 2 });
    for (const start of [0, 20, 40]) {
      table = await table.append(numbers(start, start + 20));
    }
    await syncIcebergToDelta(path);
    const rows = [];
    for await (const row of table.scan({ columns: ['_file', '_pos', 'id'] })) {
      if (row._pos === 7n) {
        rows.push({ path: row._file, position: row._pos, row: { id: row.id } });
      }
    }
    table = await table.deletePositions(rows, { format, payloadColumns: ['id'] });
    const tasks = await table.planFiles();
    assert.equal(tasks.length, 3);
    assert.equal(tasks[0].deletes[0].file.format, format.toUpperCase());
    const reads = [];
    const io = {
      async readRange(key, offset, length, size, signal) {
        reads.push(key);
        return localFileIO.readRange(key, offset, length, size, signal);
      },
    };
    const result = await readDeletedRows(noScan, tasks, { io, concurrency: 1 });
    assert.deepEqual(reads, [tasks[0].deletes[0].file.path]);
    for (const { file } of tasks) {
      assert.deepEqual([...decodeDeletionVector(result.get(file.path).frame).positions()], [7n]);
    }
    assert.equal((await syncIcebergToDelta(path, { dryRun: true })).deletesUpdated, 3);
    assert.equal((await openTable(path)).version, 0n);
    assert.equal((await syncIcebergToDelta(path, { concurrency: 1 })).deletesUpdated, 3);
    await assertSameRows(path, path, 57);
    assert.equal((await syncIcebergToDelta(path)).status, 'up-to-date');
  });
}

test('only planned file pairs contribute positions, including duplicates and exact 64-bit offsets', async () => {
  const high = 9007199254740993n;
  const first = positions('one', [
    ['a', 0n],
    ['a', 2n],
    ['b', high],
    ['old', 8n],
  ]);
  const second = positions('two', [
    ['a', 2n],
    ['a', 7n],
    ['b', 1n],
  ]);
  const tasks = [task('b', high + 1n, first), task('a', 8n, second, first), task('empty', 0n, first)];
  const reads = [];
  const io = {
    async read(path) {
      reads.push(path);
      return path === 'one' ? first.bytes : second.bytes;
    },
  };
  const result = await readDeletedRows(noScan, tasks, { io, concurrency: 2 });
  assert.deepEqual(reads.sort(), ['one', 'two']);
  assert.deepEqual(
    [...result].map(([path, { frame, count }]) => [
      path,
      count,
      [...decodeDeletionVector(frame).positions()],
    ]),
    [
      ['b', 1n, [high]],
      ['a', 3n, [0n, 2n, 7n]],
      ['empty', 0n, []],
    ],
  );
});

test('invalid positions stop preview and publication before changing a Delta mirror', async (t) => {
  const path = await temporaryFolder(t);
  let table = await (await newIceberg(path, { formatVersion: 2 })).append(numbers(0, 3));
  await syncIcebergToDelta(path);
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([{ path: file.path, position: 1n }]);
  const [
    {
      deletes: [{ file: deletion }],
    },
  ] = await table.planFiles();
  const { bytes } = positions(deletion.path, [[file.path, 3n]]);
  assert.equal(BigInt(bytes.length), deletion.fileSize);
  await writeFile(new URL(deletion.path), bytes);
  for (const dryRun of [true, false]) {
    await assert.rejects(syncIcebergToDelta(path, { dryRun }), {
      name: 'XTableError',
      code: 'CORRUPT_DATA',
      message: /position 3.*3 rows/,
    });
  }
  assert.equal((await openTable(path)).version, 0n);
  assert.deepEqual(await filesBelow(path, /_xtable/), []);
});

test('overlapping delete files cross the sparse to dense threshold without marking padding', async () => {
  const files = [
    positions('first', [
      ['data', 0n],
      ['data', 128n],
    ]),
    positions('second', [
      ['data', 7n],
      ['data', 8n],
      ['data', 128n],
    ]),
    positions('third', [
      ['data', 0n],
      ['data', 127n],
    ]),
  ];
  const objects = new Map(files.map(({ file, bytes }) => [file.path, bytes]));
  let active = 0,
    peak = 0;
  const io = {
    async read(path) {
      peak = Math.max(peak, ++active);
      await new Promise((resolve) => setImmediate(resolve));
      active--;
      return objects.get(path);
    },
  };
  const tasks = [task('data', 129n, ...files)];
  const result = await readDeletedRows(noScan, tasks, { io, concurrency: 2 });
  assert.equal(peak, 2);
  const { count, frame } = result.get('data');
  assert.equal(count, 5n);
  assert.deepEqual([...decodeDeletionVector(frame).positions()], [0n, 7n, 8n, 127n, 128n]);
});

test('rejects conflicting position metadata, invalid rows and short reads', async () => {
  const original = positions('one', [['a', 1n]]);
  const io = { read: async () => original.bytes };
  const changed = (edits) => ({ file: { ...original.file, ...edits } });
  const check = (tasks, reader = io) =>
    assert.rejects(readDeletedRows(noScan, tasks, { io: reader, concurrency: 2 }), {
      name: 'XTableError',
      code: 'CORRUPT_DATA',
    });
  await check([task('a', -1n, original)]);
  await check([task('a', 2n, changed({ recordCount: 0n }))]);
  await check([task('a', 2n, changed({ referencedDataFile: 'b' }))]);
  await check([task('b', 2n, changed({ referencedDataFile: 'b' }))]);
  await check([task('a', 2n, original), task('b', 2n, changed({ recordCount: 2n }))]);
  await check([task('a', 2n, changed({ fileSize: 1n << 54n }))]);
  await check([task('a', 2n, original)], { read: async () => original.bytes.subarray(1) });
  await check([task('a', 2n, original)], { readRange: async () => original.bytes.subarray(1) });
  const negative = positions('bad', [['a', -1n]]);
  await check([task('a', 2n, negative)], { read: async () => negative.bytes });
});

test('storage failures and cancellation stop a queued position delete read', async () => {
  const first = positions('first', [['a', 1n]]);
  const second = positions('second', [['a', 2n]]);
  const tasks = [task('a', 3n, first, second)];
  for (const method of ['read', 'readRange']) {
    for (const abort of [true, false]) {
      let reads = 0;
      const controller = new AbortController();
      const { signal } = controller;
      const reason = new Error(abort ? 'stop reading deletes' : 'storage failure');
      const io = {
        async [method](...args) {
          reads++;
          assert.equal(args.at(-1), signal);
          if (!abort) {
            throw reason;
          }
          controller.abort(reason);
          return first.bytes;
        },
      };
      await assert.rejects(
        readDeletedRows(noScan, tasks, { io, concurrency: 1, signal }),
        (e) => e === reason,
      );
      assert.equal(reads, 1);
    }
  }
});
