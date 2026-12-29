import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeZ85, frameBitmap, unframeBitmap, vectorPath, vectorReference } from '../dist/binary.js';
import { decodeBound, encodeBound, encodeUnscaled } from '../dist/bounds.js';
import { mapConcurrent } from '../dist/concurrency.js';
import { parseInterval } from '../dist/intervals.js';
import { stringifyJson } from '../dist/json.js';
import {
  decodeDeltaPath,
  encodeDeltaPath,
  localDirectory,
  localLocation,
  localPaths,
  pathWithin,
  storageKey,
} from '../dist/locations.js';
import {
  formatDateDays,
  formatDecimal,
  formatTimestampMicros,
  isLocalTime,
  parseDateDays,
  parseDecimal,
  parseInteger,
  parseLong,
  parseTimestampMicros,
  partitionValue,
} from '../dist/values.js';
import { rejectsWith } from './support/tables.mjs';

test('reads and writes dates', () => {
  const days = { '1970-01-01': 0, '1969-12-31': -1, '2024-02-29': 19_782, '0001-01-01': -719_162 };
  for (const [text, value] of Object.entries(days)) {
    assert.equal(parseDateDays(text), value);
    assert.equal(formatDateDays(value), text);
  }
  for (const text of ['2023-02-29', '2024-13-01', '2024-1-1', '', 'today']) {
    assert.equal(parseDateDays(text), undefined, text);
  }
});

test('checks expanded calendar boundaries and leap days after timezone conversion', () => {
  for (const [text, value] of [
    ['-5877641-06-23', -2_147_483_648],
    ['-271821-04-19', -100_000_001],
    ['+275760-09-14', 100_000_001],
    ['+5881580-07-11', 2_147_483_647],
  ]) {
    assert.equal(parseDateDays(text), value);
    assert.equal(formatDateDays(value), text);
  }
  assert.equal(formatDateDays(parseDateDays('+400000-02-29')), '+400000-02-29');
  for (const text of ['-5877641-06-22', '+5881580-07-12', '+400100-02-29']) {
    assert.equal(parseDateDays(text), undefined);
  }
  assert.equal(parseTimestampMicros('-290308-12-21T20:59:05.224192+01:00').micros, -(1n << 63n));
  assert.equal(parseTimestampMicros('+294247-01-10T03:00:54.775807-01:00').micros, (1n << 63n) - 1n);
  assert.equal(parseTimestampMicros('-290308-12-21T19:59:05.224191Z'), undefined);
  assert.equal(parseTimestampMicros('+294247-01-10T04:00:54.775808Z'), undefined);
});

test('reads and writes times', () => {
  const second = 1_704_164_645n * 1_000_000n;
  const times = {
    '2024-01-02 03:04:05': second,
    '2024-01-02T03:04:05.123456Z': second + 123_456n,
    '2024-01-02 03:04:05.1': second + 100_000n,
    '2024-01-02T03:04:05.123456789Z': second + 123_456n,
    '2024-01-02T05:34:05+02:30': second,
    '2024-01-01T22:04:05-0500': second,
    '2024-01-02T21:04:05+18:00': second,
    '2024-01-01T09:04:05-1800': second,
    '1969-12-31 23:59:59.999999': -1n,
  };
  for (const [text, micros] of Object.entries(times)) {
    assert.equal(parseTimestampMicros(text)?.micros, micros, text);
  }
  for (const text of ['2024-01-02 25:00:00', '2024-01-02 03:60:00', '2024-02-30 00:00:00', 'now']) {
    assert.equal(parseTimestampMicros(text), undefined, text);
  }
  assert.equal(formatTimestampMicros(-1n), '1969-12-31T23:59:59.999999');
  for (const zone of ['+99:99', '-00:60', '+0068', '+18:01', '-1900']) {
    assert.equal(parseTimestampMicros('2024-01-02T03:04:05' + zone), undefined, zone);
  }
  assert.equal(formatTimestampMicros(second, ' '), '2024-01-02 03:04:05.000000');
  assert.deepEqual(
    ['2024-01-02 03:04:05', '2024-01-02T03:04:05Z', '2024-01-02 03:04:05+01:00', null, ''].map(isLocalTime),
    [true, false, false, false, false],
  );
});

test('reads and writes decimals and integers', () => {
  const type = { precision: 5, scale: 2 };
  const decimals = { 1.5: 150n, '-1.50': -150n, 999.99: 99_999n, '.05': 5n, '1.2e1': 1200n, '1.500': 150n };
  for (const [text, unscaled] of Object.entries(decimals)) {
    assert.equal(parseDecimal(text, type), unscaled, text);
  }
  for (const text of ['1.005', '1000', '', '.', 'x', '1e999999999']) {
    assert.equal(parseDecimal(text, type), undefined, text);
  }
  assert.deepEqual(
    [formatDecimal(-5n, 2), formatDecimal(1234n, 2), formatDecimal(7n, 0)],
    ['-0.05', '12.34', '7'],
  );
  assert.deepEqual(['9223372036854775807', '9223372036854775808', '1.0'].map(parseLong), [
    2n ** 63n - 1n,
    undefined,
    undefined,
  ]);
  assert.deepEqual(['-2147483648', '2147483648'].map(parseInteger), [-(2 ** 31), undefined]);
});

test('reads partition values of the Delta log', () => {
  const values = [
    ['string', 'a', 'a'],
    ['string', '', null],
    ['int', null, null],
    ['boolean', 'false', false],
    ['int', '-3', -3],
    ['long', '9007199254740993', 9_007_199_254_740_993n],
    ['double', 'NaN', NaN],
    ['double', '-Infinity', -Infinity],
    ['float', '0.1', Math.fround(0.1)],
    ['date', '1970-01-03', 2],
    ['timestamptz', '1970-01-01T00:00:00.000001Z', 1n],
    ['decimal(10, 3)', '1.5', '1.500'],
  ];
  for (const [type, text, expected] of values) {
    assert.deepEqual(partitionValue(type, text, 'p'), expected, `${type} ${text}`);
  }
  for (const [type, text] of [
    ['boolean', 'yes'],
    ['int', '1.5'],
    ['double', 'one'],
    ['date', '1970-02-30'],
  ]) {
    assert.throws(() => partitionValue(type, text, 'p'), rejectsWith('CORRUPT_DATA', /column p/));
  }
});

const hex = (bytes) => (bytes === undefined ? undefined : Buffer.from(bytes).toString('hex'));

test('encodes Delta statistics as Iceberg bounds', () => {
  const encode = (type, text, side = 'lower', { isNumber = true, asFloat = false } = {}) =>
    hex(encodeBound(type, { text, isNumber }, side, asFloat));
  assert.equal(encode('int', '-2'), 'feffffff');
  assert.equal(encode('int', '2147483648'), undefined);
  assert.equal(encode('long', '9007199254740993'), '0100000000002000');
  assert.equal(encode('string', 'é', 'lower', { isNumber: false }), 'c3a9');
  assert.equal(encode('string', '5'), undefined);
  assert.equal(encode('string', 'x'.repeat(257), 'upper', { isNumber: false }), undefined);
  assert.equal(encode('string', '\ud800', 'upper', { isNumber: false }), undefined);
  assert.equal(encode('decimal(9, 2)', '-1.28'), '80');
  assert.equal(encode('decimal(9, 2)', '1.28'), '0080');
  // Both zeros are inside of the bounds.
  assert.equal(encode('double', '0', 'lower'), '0000000000000080');
  assert.equal(encode('double', '-0.0', 'upper'), '0000000000000000');
  // A column that widened from float has the value of the float.
  const float = Buffer.alloc(8);
  float.writeDoubleLE(Math.fround(0.1));
  assert.equal(encode('double', '0.1', 'lower', { asFloat: true }), hex(float));
  // Statistics with milliseconds stand for the whole millisecond.
  const time = (side, text) =>
    Buffer.from(encode('timestamptz', text, side, { isNumber: false }), 'hex').readBigInt64LE();
  assert.equal(time('lower', '1970-01-01T00:00:00.001Z'), 1000n);
  assert.equal(time('upper', '1970-01-01T00:00:00.001Z'), 1999n);
  assert.equal(time('upper', '1970-01-01T00:00:00.001000Z'), 1000n);
});

test('decodes Iceberg bounds as Delta statistics', () => {
  const decode = (type, bytes, side = 'lower') => stringifyJson(decodeBound(type, bytes, side));
  const long = (value) => {
    const bytes = Buffer.alloc(8);
    bytes.writeBigInt64LE(value);
    return bytes;
  };
  assert.equal(decode('long', long(9_007_199_254_740_993n)), '9007199254740993');
  assert.equal(decode('long', Buffer.from('feffffff', 'hex')), '-2');
  assert.equal(decode('decimal(9, 2)', encodeUnscaled(-128n)), '-1.28');
  assert.equal(decode('string', Buffer.from('a"b')), '"a\\"b"');
  assert.equal(decode('string', Buffer.from([0xc3])), undefined);
  assert.equal(decode('double', Buffer.from('0000000000000080', 'hex')), '-0.0');
  assert.equal(decode('double', Buffer.from('000000000000f87f', 'hex')), undefined);
  assert.equal(decode('timestamptz', long(1001n), 'lower'), '"1970-01-01T00:00:00.001Z"');
  assert.equal(decode('timestamptz', long(1001n), 'upper'), '"1970-01-01T00:00:00.002Z"');
  assert.equal(decode('timestamp', long(-1n), 'lower'), '"1969-12-31T23:59:59.999"');
  assert.equal(decode('date', Buffer.from('ffffff7f', 'hex')), undefined);
  assert.equal(decode('binary', Buffer.from([1])), undefined);
});

test('writes unscaled decimals in as few bytes as possible', () => {
  const values = {
    0: '00',
    127: '7f',
    128: '0080',
    '-1': 'ff',
    '-128': '80',
    '-129': 'ff7f',
    65_536: '010000',
  };
  for (const [value, expected] of Object.entries(values)) {
    assert.equal(hex(encodeUnscaled(BigInt(value))), expected);
  }
});

test('reads Delta durations', () => {
  assert.equal(parseInterval('interval 1 week'), 604_800_000);
  assert.equal(parseInterval('INTERVAL 2 days 3 hours'), 183_600_000);
  assert.equal(parseInterval('30 days'), 2_592_000_000);
  assert.equal(parseInterval('  INTERVAL 60 days 1 Microsecond  '), 5_184_000_001);
  assert.equal(parseInterval('600 microseconds 400 microseconds'), 1);
  assert.equal(parseInterval('1 millisecond 1001 microseconds'), 3);
  assert.equal(parseInterval('0 seconds'), 0);
  assert.equal(parseInterval('9007199254740991000 microseconds'), Number.MAX_SAFE_INTEGER);
  for (const text of [
    undefined,
    '',
    'interval 1 month',
    'interval x days',
    'interval -1 days',
    'interval 1 day -1 hour',
    'interval 5 hours extra',
    'bad 1 week',
    '1 day extra 2 hours',
    '1.5 hours',
    '1e3 seconds',
    '1 constructor',
    '00000000000000000001 seconds',
    '9007199254740991001 microseconds',
  ]) {
    assert.equal(parseInterval(text), undefined, text);
  }
});

test('reads deletion vector references', () => {
  // Examples of the Delta protocol.
  assert.equal(
    vectorPath('ab^-aqEH.-t@S}K{vb[*k^'),
    'ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin',
  );
  assert.equal(hex(decodeZ85('HelloWorld')), '864fd26fb559f75b');
  const uuid = 'd2c639aa-8816-431a-aaf6-d3fe2512ff61';
  assert.equal(vectorPath(vectorReference('_xtable', uuid)), `_xtable/deletion_vector_${uuid}.bin`);
  const bitmap = Buffer.from('d1d339640000000000000000', 'hex');
  const frame = frameBitmap(bitmap);
  assert.deepEqual(Buffer.from(unframeBitmap(frame, 'x')), bitmap);
  frame[frame.length - 1] ^= 1;
  assert.throws(() => unframeBitmap(frame, 'x'), rejectsWith('CORRUPT_DATA'));
});

test('translates locations', () => {
  assert.equal(localLocation('/data/orders'), 'file:///data/orders');
  assert.equal(localLocation('/data/a b'), 'file:/data/a b');
  assert.deepEqual(localPaths('file:///a%20b'), ['/a b', '/a%20b']);
  assert.deepEqual(localPaths('file:/a%20b'), ['/a%20b']);
  assert.deepEqual(localPaths('s3://bucket/key'), []);
  assert.equal(localDirectory('file:///data/a%20b'), '/data/a b');
  assert.throws(() => localDirectory('gs://bucket/x'), rejectsWith('INVALID_ARGUMENT'));
  assert.equal(encodeDeltaPath('p=a b/ü%.parquet'), 'p=a%20b/%C3%BC%25.parquet');
  assert.equal(decodeDeltaPath('p=a%20b/%C3%BC%25.parquet'), 'p=a b/ü%.parquet');
  assert.throws(() => decodeDeltaPath('%zz'), rejectsWith('CORRUPT_DATA'));
  assert.equal(storageKey('s3a://bucket/key/'), 's3://bucket/key');
  assert.equal(pathWithin('/a', '/a/b'), 'b');
  assert.equal(pathWithin('/a', '/ab'), undefined);
  assert.equal(pathWithin('/a', '/a/..b'), '..b');
});

test('limits concurrent work and stops at the first failure', async () => {
  let running = 0;
  let most = 0;
  const results = await mapConcurrent([5, 1, 3, 2, 4], 2, async (value) => {
    most = Math.max(most, ++running);
    await new Promise((resolve) => {
      setTimeout(resolve, value);
    });
    running--;
    return value * 2;
  });
  assert.deepEqual([results, most], [[10, 2, 6, 4, 8], 2]);

  let started = 0;
  const failing = mapConcurrent(Array.from({ length: 100 }), 4, async () => {
    started++;
    await undefined;
    throw new Error('stop');
  });
  await assert.rejects(failing, /stop/);
  assert.ok(started <= 8, String(started));
});

test('checks typed bounds for signed, widened, nested and exact values', async () => {
  const { fileMetrics, sourceMetricsKey } = await import('../dist/delta-to-iceberg/metrics.js');
  const fields = [
    {
      id: 1,
      name: 'nested',
      type: {
        type: 'struct',
        fields: [
          { id: 2, name: 'wide', type: 'long' },
          { id: 3, name: 'date', type: 'date' },
          { id: 4, name: 'float', type: 'float' },
          { id: 5, name: 'double', type: 'double' },
          { id: 6, name: 'time', type: 'timestamp' },
          { id: 7, name: 'word', type: 'string' },
          { id: 8, name: 'money', type: 'decimal(32,2)' },
          { id: 9, name: 'count', type: 'int' },
        ],
      },
    },
  ];
  const names = new Map([[1, 'physical']]);
  const tree = (values) => ({ physical: values });
  const small = tree({
    wide: 9007199254740993n,
    date: '1969-12-31',
    float: -4.5,
    double: 1.75,
    time: '1969-12-31T23:59:59.000000',
    word: '\ue000',
    money: '-9007199254740993.24',
    count: -1,
  });
  const large = tree({
    wide: 9007199254740994n,
    date: '1970-01-01',
    float: -3.5,
    double: 1.85,
    time: '1970-01-01T00:00:00.000000',
    word: '𐀀',
    money: '-9007199254740993.23',
    count: 1,
  });
  const file = (minValues, maxValues) => ({ stats_parsed: { numRecords: 2, minValues, maxValues } });
  const metrics = (min, max) => fileMetrics(file(min, max), 2n, fields, names, new Set());
  const valid = metrics(small, large);
  assert.deepEqual([...valid.lowerBounds.keys()], [2, 3, 4, 5, 6, 7, 8, 9]);
  assert.deepEqual(metrics(large, small), {});
  const key = sourceMetricsKey({ fields, partitionFields: [], storageNames: names });
  for (const values of [
    { wide: 9007199254740993n },
    { money: '-9007199254740993.24' },
    { float: -3.5, double: 2.5 },
  ]) {
    const item = file(tree(values), tree(values));
    const stats = stringifyJson(item.stats_parsed).replaceAll(
      '"-9007199254740993.24"',
      '-9007199254740993.24',
    );
    assert.equal(key({ stats }), key(item));
  }
  assert.notEqual(
    key({ stats: '{"minValues":{"physical":{"wide":9007199254740993}}}' }),
    key({ stats: '{"minValues":{"physical":{"wide":9007199254740992}}}' }),
  );
});

test('Delta statistics preserve nested physical names and compare widened numeric bounds in their original widths', async () => {
  const { fileStatistics } = await import('../dist/iceberg-to-delta/statistics.js');
  const int = (n) => {
    const b = Buffer.alloc(4);
    b.writeInt32LE(n);
    return b;
  };
  const long = (n) => {
    const b = Buffer.alloc(8);
    b.writeBigInt64LE(n);
    return b;
  };
  const float = (n) => {
    const b = Buffer.alloc(4);
    b.writeFloatLE(n);
    return b;
  };
  const dbl = (n) => {
    const b = Buffer.alloc(8);
    b.writeDoubleLE(n);
    return b;
  };
  const fields = [
    {
      id: 1,
      name: 'a',
      type: {
        type: 'struct',
        fields: [
          { id: 2, name: 'id', type: 'long' },
          { id: 3, name: 'price', type: 'double' },
          { id: 4, name: 'count', type: 'long' },
          { id: 5, name: 'bad', type: 'double' },
          { id: 6, name: 'huge', type: 'long' },
          { id: 7, name: 'nan', type: 'double' },
        ],
      },
    },
  ];
  const names = new Map([
    [1, '__proto__'],
    [2, 'constructor'],
  ]);
  const file = {
    recordCount: 4n,
    lowerBounds: new Map([
      [2, int(-3)],
      [3, float(-1.5)],
      [4, long(5n)],
      [5, dbl(-0.5)],
      [6, long(9007199254740993n)],
      [7, dbl(2)],
    ]),
    upperBounds: new Map([
      [2, long(9n)],
      [3, dbl(4.5)],
      [4, int(-2)],
      [5, float(-1.5)],
      [7, dbl(4)],
    ]),
    nanCounts: new Map([
      [3, 0n],
      [5, 0n],
      [7, 1n],
    ]),
    nullCounts: new Map([
      [2, 0n],
      [3, 1n],
      [4, 0n],
      [5, 1n],
      [7, 3n],
    ]),
  };
  const text = fileStatistics(file, fields, names, true);
  assert.match(text, /"huge":9007199254740993/);
  const stats = JSON.parse(text);
  assert.deepEqual(Object.keys(stats.minValues.__proto__), ['constructor', 'price', 'huge']);
  assert.deepEqual(stats.maxValues.__proto__, { constructor: 9, price: 4.5 });
  assert.deepEqual(stats.nullCount.__proto__, { constructor: 0, price: 1 });
  assert.equal(stats.tightBounds, false);
});
