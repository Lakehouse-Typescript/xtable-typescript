import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeDeletionVector, encodeDeletionVector } from 'iceberg-typescript/puffin';
import { readDeletedRows } from '../dist/iceberg-to-delta/deletes.js';
import { syncIcebergToDelta } from '../dist/index.js';
import { assertSameRows, newIceberg, numbers, temporaryFolder } from './support/tables.mjs';

function task(path, count) {
  return { file: { path, recordCount: BigInt(count) }, deletes: [{ file: { format: 'PARQUET' } }] };
}

test('scans bounded groups and encodes only real positions, including the final partial byte', async () => {
  const files = [
    [0, []],
    [1, [0]],
    [7, []],
    [8, [0, 7]],
    [9, [7, 8]],
    [16, [0, 8, 15]],
    [17, [1, 7, 9, 16]],
  ];
  const tasks = files.map(([count]) => task(String(count), count));
  const batches = [];
  const table = {
    async *scanColumns({ columns }, batch) {
      assert.deepEqual(columns, ['_file', '_pos']);
      batches.push(batch.map(({ file }) => file.path));
      for (const { file } of batch.toReversed()) {
        const [count, removed] = files.find(([size]) => String(size) === file.path);
        for (let pos = count - 1; pos >= 0; pos--) {
          if (!removed.includes(pos)) {
            yield { rowCount: 1, columns: { _file: [file.path], _pos: [BigInt(pos)] } };
          }
        }
      }
    },
  };
  const result = await readDeletedRows(table, tasks, { concurrency: 3 });
  assert.deepEqual(batches, [['0', '1', '7'], ['8', '9', '16'], ['17']]);
  assert.deepEqual(
    [...result.keys()],
    files.map(([count]) => String(count)),
  );
  for (const [size, removed] of files) {
    const { frame, count } = result.get(String(size));
    assert.equal(count, BigInt(removed.length));
    assert.deepEqual([...decodeDeletionVector(frame).positions()], removed.map(BigInt));
  }
});

test('empty plans and direct Puffin vectors skip row scans', async () => {
  const table = { scanColumns: () => assert.fail('unexpected row scan') };
  const { bytes } = encodeDeletionVector([0n, 8n]);
  const io = { read: async () => bytes };
  const options = { concurrency: 1, io };
  assert.equal((await readDeletedRows(table, [], options)).size, 0);
  const vector = {
    path: 'deletes.puffin',
    fileSize: BigInt(bytes.length),
    referencedDataFile: 'data',
    format: 'PUFFIN',
    contentOffset: 0n,
    contentSize: BigInt(bytes.length),
    recordCount: 2n,
  };
  const rows = await readDeletedRows(
    table,
    [{ file: { path: 'data', recordCount: 9n }, deletes: [{ file: vector }] }],
    options,
  );
  assert.deepEqual(rows.get('data'), { frame: bytes, count: 2n });
});

test('cancellation stops before allocating or scanning the next group', async () => {
  const controller = new AbortController();
  const { signal } = controller;
  const calls = [];
  const table = {
    async *scanColumns(options, batch) {
      assert.equal(options.signal, signal);
      calls.push(batch.map(({ file }) => file.path));
      yield { rowCount: 1, columns: { _file: ['first'], _pos: [0n] } };
      controller.abort(new Error('cancelled scan'));
    },
  };
  const tasks = [task('first', 1), task('second', 1)];
  for (let i = 0; i < 2; i++) {
    await assert.rejects(readDeletedRows(table, tasks, { concurrency: 1, signal }), /cancelled scan/);
  }
  assert.deepEqual(calls, [['first']]);
});

test('a position outside the file cannot wrap around or set a padding bit', async () => {
  for (const pos of [-1n, 9n, 1n << 32n, undefined]) {
    const table = {
      async *scanColumns() {
        yield { rowCount: 1, columns: { _file: ['data'], _pos: [pos] } };
      },
    };
    await assert.rejects(readDeletedRows(table, [task('data', 9)], { concurrency: 1 }), {
      code: 'CORRUPT_DATA',
    });
  }
});

test('mirrors position and equality deletes across multiple Iceberg v2 scan groups', async (context) => {
  const path = await temporaryFolder(context);
  let table = await newIceberg(path, { formatVersion: 2 });
  for (const start of [0, 9, 18]) {
    table = await table.append(numbers(start, start + 9));
  }
  await syncIcebergToDelta(path);
  const files = await table.planFiles();
  table = await table.deletePositions(files.map(({ file }) => ({ path: file.path, position: 7n })));
  await table.deleteEqual(['id'], [{ id: 1n }, { id: 9n }, { id: 26n }]);
  const result = await syncIcebergToDelta(path, { concurrency: 1 });
  assert.equal(result.deletesUpdated, 3);
  await assertSameRows(path, path, 21);
  assert.equal((await syncIcebergToDelta(path)).status, 'up-to-date');
});

function vectorTasks(sizes, start = 4n) {
  const bytes = Buffer.concat(sizes.map((size) => encodeDeletionVector([BigInt(size - 1)]).bytes));
  let offset = start;
  const tasks = sizes.map((size, i) => {
    const file = { path: 'data-' + i, recordCount: BigInt(size) };
    const contentSize = BigInt(encodeDeletionVector([BigInt(size - 1)]).bytes.length);
    const vector = {
      path: 'shared.puffin',
      format: 'PUFFIN',
      fileSize: start + BigInt(bytes.length),
      contentOffset: offset,
      contentSize,
      recordCount: 1n,
      referencedDataFile: file.path,
    };
    offset += contentSize;
    return { file, deletes: [{ file: vector }] };
  });
  return { tasks, bytes };
}

test('adjacent Puffin blobs share an exact read with 64-bit offsets and retain task order', async () => {
  const start = 9007199254740993n;
  const { tasks, bytes } = vectorTasks([3, 100, 70000], start);
  let reads = 0;
  const io = {
    async readRange(path, offset, length, fileSize) {
      reads++;
      assert.deepEqual(
        [path, offset, length, fileSize],
        ['shared.puffin', start, bytes.length, start + BigInt(bytes.length)],
      );
      return bytes;
    },
  };
  const result = await readDeletedRows({}, tasks.toReversed(), { concurrency: 2, io });
  assert.equal(reads, 1);
  assert.deepEqual([...result.keys()], ['data-2', 'data-1', 'data-0']);
  for (const { file } of tasks) {
    assert.deepEqual(
      [...decodeDeletionVector(result.get(file.path).frame).positions()],
      [file.recordCount - 1n],
    );
  }
});

test('sparse Puffin ranges skip gaps and whole-object readers fetch a shared file once', async () => {
  const { tasks, bytes } = vectorTasks([3, 4, 5], 0n);
  const selected = [tasks[0], tasks[2]];
  let reads = 0;
  const io = {
    async read() {
      reads++;
      return bytes;
    },
  };
  const result = await readDeletedRows({}, selected, { concurrency: 1, io });
  assert.equal(reads, 1);
  let total = 0;
  const ranged = await readDeletedRows({}, selected, {
    concurrency: 2,
    io: {
      async readRange(_, offset, length) {
        total += length;
        return bytes.subarray(Number(offset), Number(offset) + length);
      },
    },
  });
  assert.deepEqual(ranged, result);
  assert.equal(total, bytes.length - Number(tasks[1].deletes[0].file.contentSize));
});

test('Puffin vectors must fit their data file and exactly match their blob range', async () => {
  for (const defect of ['position', 'reference', 'negative', 'truncated', 'overlap', 'abort']) {
    const { tasks, bytes } = vectorTasks([3, 5], 0n);
    const first = tasks[0].deletes[0].file;
    const controller = new AbortController();
    if (defect === 'position') {
      tasks[0].file.recordCount = 2n;
    }
    if (defect === 'reference') {
      first.referencedDataFile = 'another';
    }
    if (defect === 'negative') {
      first.contentOffset = -1n;
    }
    if (defect === 'overlap') {
      tasks[1].deletes[0].file.contentOffset--;
    }
    const io = {
      async readRange() {
        if (defect === 'abort') {
          controller.abort();
        }
        return defect === 'truncated' ? bytes.subarray(0, -1) : bytes;
      },
    };
    await assert.rejects(
      readDeletedRows({}, tasks, { concurrency: 1, io, signal: controller.signal }),
      defect === 'abort' ? { name: 'AbortError' } : { code: 'CORRUPT_DATA' },
    );
  }
});

test('reads a standalone Delta vector in one request and checks its file version', async () => {
  const { readDeltaVectors } = await import('../dist/delta-to-iceberg/vectors.js');
  const { bytes } = encodeDeletionVector([0n, 2n]);
  const descriptor = {
    storageType: 'p',
    pathOrInlineDv: 'file:///deletes.bin',
    offset: 1,
    sizeInBytes: bytes.length - 8,
    cardinality: 2,
  };
  for (const version of [1, 2]) {
    let reads = 0;
    const source = {
      vectorReader: () => async (offset, length) => {
        reads++;
        assert.deepEqual([offset, length], [0, bytes.length + 1]);
        return Buffer.concat([Buffer.of(version), bytes]);
      },
    };
    const file = { path: 'data', deletionVector: descriptor };
    const value = readDeltaVectors(source, [file], 1);
    if (version === 1) {
      assert.deepEqual((await value).get(file).frame, bytes);
    } else {
      await assert.rejects(value, { code: 'UNSUPPORTED_FEATURE' });
    }
    assert.equal(reads, 1);
  }
});

test('concurrent Delta reads share one version check per plan, even with a late first blob', async () => {
  const { planDeletes } = await import('../dist/delta-to-iceberg/files.js');
  const { bytes } = encodeDeletionVector([0n, 3n]);
  const contents = Buffer.concat([Buffer.of(1), bytes, bytes, bytes]);
  const calls = [];
  const source = {
    vectorReader: () => async (offset, length) => {
      calls.push([offset, length]);
      await new Promise((resolve) => setImmediate(resolve));
      return contents.subarray(offset, offset + length);
    },
  };
  const added = [0, 1, 2].map((i) => ({
    location: 'file-' + i,
    partition: [],
    add: {
      path: 'file-' + i,
      deletionVector: {
        pathOrInlineDv: 'file:///deletes.bin',
        storageType: 'p',
        offset: 1 + bytes.length * i,
        cardinality: 2,
        sizeInBytes: bytes.length - 8,
      },
    },
  }));
  for (const files of [added, added.toReversed()]) {
    calls.length = 0;
    const result = await planDeletes(source, { added: files, kept: [], removed: [] }, undefined, {
      formatVersion: 3,
      concurrency: 3,
    });
    assert.deepEqual(
      result.replaced.map((x) => x.rows.count),
      [2n, 2n, 2n],
    );
    assert.equal(calls.filter(([offset]) => offset === 0).length, 1);
    assert.deepEqual(calls, [[0, contents.length]]);
  }
  contents[0] = 2;
  await assert.rejects(
    planDeletes(source, { added, kept: [], removed: [] }, undefined, { formatVersion: 3, concurrency: 3 }),
    { code: 'UNSUPPORTED_FEATURE' },
  );
});

test('duplicate survivors in different scan batches cannot hide a missing position', async () => {
  const table = {
    async *scanColumns() {
      for (const pos of [0n, 1n, 0n]) {
        yield { rowCount: 1, columns: { _file: ['data'], _pos: [pos] } };
      }
    },
  };
  await assert.rejects(readDeletedRows(table, [task('data', 3)], { concurrency: 1 }), {
    code: 'CORRUPT_DATA',
    message: /Duplicate/,
  });
});

test('reuse depends on the whole delete descriptor and handles path delimiters', async () => {
  const { deletesKey } = await import('../dist/iceberg-to-delta/deletes.js');
  const { hasCurrentDeletes } = await import('../dist/iceberg-to-delta/files.js');
  const key = (...files) => deletesKey({ deletes: files.map((file) => ({ file })) });
  const file = {
    format: 'PUFFIN',
    path: 'a',
    contentOffset: 1n,
    contentSize: 100n,
    recordCount: 7n,
    referencedDataFile: 'data',
  };
  for (const change of [
    { format: 'PARQUET' },
    { contentOffset: 2n },
    { contentSize: 101n },
    { recordCount: 8n },
    { referencedDataFile: 'other' },
    { equalityIds: [1] },
  ]) {
    assert.notEqual(key(file), key({ ...file, ...change }));
  }
  const other = { path: 'b' };
  assert.equal(key(file, other), key(other, file));
  assert.notEqual(key({ path: 'a#\nb' }), key({ path: 'a' }, other));
  assert.equal(hasCurrentDeletes({ active: { deletionVector: { cardinality: 1n } } }), false);
});

test('packed Delta reads skip gaps, share exact ranges and keep descriptor order', async () => {
  const { planDeletes } = await import('../dist/delta-to-iceberg/files.js');
  const { bytes: first } = encodeDeletionVector([2n]);
  const { bytes: last } = encodeDeletionVector([5n, 8n]);
  const gap = Buffer.alloc(4096, 255);
  const packed = Buffer.concat([Buffer.of(1), first, gap, last]);
  const calls = [];
  const source = {
    vectorReader: () => async (offset, length) => {
      calls.push([offset, length]);
      return packed.subarray(offset, offset + length);
    },
  };
  const entry = (path, offset, frame, cardinality) => ({
    location: path,
    partition: [],
    add: {
      path,
      deletionVector: {
        storageType: 'p',
        pathOrInlineDv: 'file:///packed.bin',
        offset,
        cardinality,
        sizeInBytes: frame.length - 8,
      },
    },
  });
  const start = 1 + first.length + gap.length;
  const added = [entry('b', start, last, 2), entry('a', 1, first, 1)];
  const kept = [{ ...entry('c', start, last, 2), task: { deletes: [] } }];
  const options = { formatVersion: 3, concurrency: 3 };
  const result = await planDeletes(source, { added, kept }, undefined, options);
  assert.deepEqual(calls, [
    [0, first.length + 1],
    [start, last.length],
  ]);
  assert.deepEqual(
    result.replaced.map(({ location, rows }) => [
      location,
      [...decodeDeletionVector(rows.frame).positions()],
    ]),
    [
      ['b', [5n, 8n]],
      ['a', [2n]],
      ['c', [5n, 8n]],
    ],
  );
  calls.length = 0;
  await planDeletes(source, { added: [], kept }, undefined, options);
  assert.deepEqual(calls, [
    [0, 1],
    [start, last.length],
  ]);
  calls.length = 0;
  kept[0].add.deletionVector.cardinality = 3;
  await assert.rejects(planDeletes(source, { added, kept }, undefined, options), { code: 'CORRUPT_DATA' });
});

test('packed Delta reads check ranges, checksum, cancellation and version before accepting any frame', async () => {
  const { readDeltaVectors } = await import('../dist/delta-to-iceberg/vectors.js');
  const { bytes } = encodeDeletionVector([1n]);
  for (const problem of ['truncated', 'corrupt', 'overlap', 'abort', 'version', 'zero', 'huge']) {
    const data = Buffer.concat([Buffer.of(1), bytes, bytes]);
    const controller = new AbortController();
    const files = [1, 1 + bytes.length].map((offset) => ({
      path: 'row-' + offset,
      deletionVector: {
        storageType: 'p',
        pathOrInlineDv: 'file:///d.bin',
        offset,
        sizeInBytes: bytes.length - 8,
        cardinality: 1,
      },
    }));
    if (problem === 'overlap') {
      files[1].deletionVector.offset--;
    }
    if (problem === 'corrupt') {
      data[data.length - 1] ^= 1;
    }
    if (problem === 'zero') {
      files[0].deletionVector.offset = 0;
    }
    if (problem === 'huge') {
      files[0].deletionVector.sizeInBytes = 2 ** 31;
    }
    if (problem === 'version') {
      data[0] = 2;
    }
    const source = {
      vectorReader: () => async (offset, length) => {
        if (problem === 'abort') {
          controller.abort();
        }
        return data.subarray(offset, offset + length - (problem === 'truncated' ? 1 : 0));
      },
    };
    const failure = { code: problem === 'version' ? 'UNSUPPORTED_FEATURE' : 'CORRUPT_DATA' };
    await assert.rejects(
      readDeltaVectors(source, files, 3, controller.signal),
      problem === 'abort' ? { name: 'AbortError' } : failure,
    );
  }
});
