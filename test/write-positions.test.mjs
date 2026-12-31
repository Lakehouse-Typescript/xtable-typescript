import assert from 'node:assert/strict';
import { test } from 'node:test';
import { FileContent } from 'iceberg-typescript/manifests';
import { decodeParquet } from 'iceberg-typescript/parquet';
import { encodeDeletionVector } from 'iceberg-typescript/puffin';
import { writeDeletes } from '../dist/delta-to-iceberg/deletes.js';
import { positionDeleteSchema } from '../dist/iceberg-schema.js';
import { readFooter } from '../dist/parquet/footer.js';

const dataFile = 's3://warehouse/orders/part=東京/data.parquet';
const groupSize = 65_536;
const high = 9_007_199_254_740_993n;

function* positions(count) {
  for (let i = 0; i < count; i++) {
    yield high + BigInt(i * 3);
  }
}

function file(count) {
  const { bytes, cardinality } = encodeDeletionVector(positions(count));
  return {
    path: dataFile,
    partition: { part: '東京' },
    specId: 7,
    rows: { frame: bytes, count: cardinality },
  };
}

function write(input, io, signal) {
  return writeDeletes([input], {
    io,
    folder: 's3://warehouse/deletes',
    formatVersion: 2,
    concurrency: 1,
    signal,
  });
}

test('one v2 delete file streams sorted 64-bit positions across full and partial row groups', async () => {
  const count = 2 * groupSize + 1;
  const input = file(count);
  const chunks = [];
  let destination;
  let finished = false;
  const [descriptor] = await write(input, {
    async createWriter(path) {
      destination = path;
      return {
        async append(bytes) {
          assert.equal(finished, false);
          chunks.push(bytes);
        },
        async finish() {
          finished = true;
        },
        async abort() {
          assert.fail('unexpected abort');
        },
      };
    },
    write: () => assert.fail('unexpected whole-file write'),
  });
  assert.ok(finished);
  assert.ok(chunks.length >= 3);
  const bytes = Buffer.concat(chunks);
  assert.deepEqual(descriptor, {
    content: FileContent.PositionDeletes,
    format: 'PARQUET',
    path: destination,
    fileSize: bytes.length,
    recordCount: BigInt(count),
    referencedDataFile: dataFile,
    partition: input.partition,
    specId: 7,
  });
  const footer = await readFooter(
    async (offset, size) => bytes.subarray(offset, offset + size),
    bytes.length,
    destination,
  );
  assert.equal(footer.rows, BigInt(count));
  assert.deepEqual(
    footer.columns.map(({ id, name, repetition }) => [id, name, repetition]),
    [
      [2147483546, 'file_path', 'required'],
      [2147483545, 'pos', 'required'],
    ],
  );
  const rows = await decodeParquet(bytes, positionDeleteSchema);
  assert.equal(rows.length, count);
  for (let i = 0; i < rows.length; i++) {
    assert.equal(rows[i].file_path, dataFile);
    assert.equal(rows[i].pos, high + BigInt(i * 3));
  }
  // Some adapters support staged writes only for certain locations.
  let writes = 0;
  await write(input, {
    async createWriter() {},
    async write(_path, whole) {
      writes++;
      assert.equal(Buffer.compare(bytes, whole), 0);
    },
  });
  assert.equal(writes, 1);
});

test('v2 position writes abort staging on cancellation and storage failure', async () => {
  const input = file(groupSize + 1);
  for (const failure of ['cancel', 'append', 'finish']) {
    const controller = new AbortController();
    const reason = new Error(failure);
    const calls = [];
    const io = {
      async createWriter(_path, signal) {
        assert.equal(signal, controller.signal);
        return {
          async append() {
            calls.push('append');
            if (failure === 'cancel') {
              controller.abort(reason);
            } else if (failure === 'append') {
              throw reason;
            }
          },
          async finish() {
            calls.push('finish');
            throw reason;
          },
          async abort() {
            calls.push('abort');
            throw new Error('cleanup failed');
          },
        };
      },
    };
    await assert.rejects(write(input, io, controller.signal), (error) => error === reason);
    if (failure === 'finish') {
      assert.deepEqual(calls.slice(-2), ['finish', 'abort']);
    } else {
      assert.deepEqual(calls, ['append', 'abort']);
    }
  }
});

test('whole-file storage can cancel between v2 row groups before any write', async () => {
  const input = file(groupSize + 1);
  const controller = new AbortController();
  const reason = new Error('stop encoding');
  const io = { write: () => assert.fail('unexpected write after cancellation') };
  setImmediate(() => controller.abort(reason));
  await assert.rejects(write(input, io, controller.signal), (error) => error === reason);
});

test('one v2 row group needs no staged writer, including at the group boundary', async () => {
  for (const count of [0, 1, groupSize]) {
    let bytes;
    const [descriptor] = await write(file(count), {
      createWriter: () => assert.fail('unexpected staged write'),
      async write(_path, data) {
        bytes = data;
      },
    });
    const rows = await decodeParquet(bytes, positionDeleteSchema);
    assert.equal(rows.length, count);
    assert.equal(descriptor.fileSize, bytes.length);
    assert.equal(descriptor.recordCount, BigInt(count));
    if (count) {
      assert.equal(rows.at(-1).pos, high + BigInt((count - 1) * 3));
    }
  }
});
