import assert from 'node:assert/strict';
import test from 'node:test';
import { SqlSession, binary, date, decimal, time, timestamp } from 'iceberg-sql';
import { writeParquet } from 'parquet-typescript';
import { openParquet } from '../dist/datasets/parquet.js';

function context(overrides = {}) {
  return {
    signal: new AbortController().signal,
    maxScannedRows: 100_000, maxWorkingMemoryBytes: 32 * 1024 * 1024,
    ...overrides,
  };
}

function range(bytes) {
  const reads = [];
  return {
    size: bytes.length, reads,
    async read(offset, length, signal) {
      signal?.throwIfAborted();
      assert.ok(offset >= 0 && length >= 0 && offset + length <= bytes.length);
      reads.push({ offset, length });
      return bytes.subarray(offset, offset + length);
    },
  };
}

const ids = [{ name: 'id', type: 'int', required: true }];
const fileOf = (...values) => range(writeParquet(ids, values.map(id => ({ id }))));
const query = (provider, sql) => new SqlSession().register('events', provider).query(sql);

test('Parquet SQL keeps exact integers, decimals, temporal units, binary and nulls', async () => {
  const schema = [
    { name: 'id', type: 'long' }, { name: 'price', type: 'decimal(23,4)' },
    { name: 'day_value', type: 'date' }, { name: 'clock', type: 'time' },
    { name: 'created', type: 'timestamp' }, { name: 'observed', type: 'timestamptz_ns' },
    { name: 'marker', type: 'binary' }, { name: 'tag', type: 'fixed[2]' },
    { name: 'label', type: 'string' }, { name: 'flag', type: 'boolean' },
    { name: 'ratio', type: 'float' }, { name: 'amount', type: 'double' },
  ];
  const first = {
    id: 9_007_199_254_740_993n, price: '-1234567890123456789.1234',
    day_value: -1, clock: 86_399_999_999n, created: -123456n, observed: 1_700_000_000_000_000_123n,
    marker: Uint8Array.of(0, 255, 1), tag: Uint8Array.of(128, 5), label: 'München',
    flag: false, ratio: 1.25, amount: -2.125,
  };
  const file = range(writeParquet(schema, [first, {}]));
  const { provider, rowCount } = await openParquet([{ ...file, expectedRows: 2 }], context());
  assert.equal(rowCount, 2n);
  assert.equal(provider.columns[1].icebergType, 'decimal(23,4)');
  const result = await query(provider, 'SELECT * FROM events');
  assert.deepEqual(result.rows, [
    [first.id, decimal(first.price), date(-1), time(first.clock), timestamp(-123456000n),
      timestamp(first.observed, true), binary(first.marker), binary(first.tag), first.label, false, 1.25, -2.125],
    schema.map(() => null),
  ]);
  const filtered = await query(provider, 'SELECT label, id FROM events WHERE price < 0');
  assert.deepEqual(filtered.rows, [[first.label, first.id]]);
});

test('empty Parquet datasets retain typed columns and skip all page reads', async () => {
  const empty = fileOf();
  const { provider, rowCount } = await openParquet([empty], context());
  assert.equal(rowCount, 0n);
  assert.deepEqual(provider.columns, [{ name: 'id', type: 'integer', nullable: false }]);
  empty.reads.length = 0;
  const result = await query(provider, 'SELECT * FROM events');
  assert.equal(result.columns[0].type, 'integer');
  assert.deepEqual(result.rows, []);
  assert.deepEqual((await query(provider, 'SELECT count(*) FROM events')).rows, [[0n]]);
  assert.deepEqual(empty.reads, []);
});

test('files stream in order, aligning columns by name and normalizing timestamp units per file', async () => {
  const a = range(writeParquet([...ids, { name: 'at_time', type: 'timestamp' }], [
    { id: 5, at_time: -5n }, { id: 3, at_time: null },
  ]));
  const b = range(writeParquet([{ name: 'at_time', type: 'timestamp_ns' }, { name: 'id', type: 'int' }], [
    { id: 2, at_time: 1001n }, { id: null, at_time: -1n },
  ]));
  const { provider, rowCount } = await openParquet([a, b], context());
  assert.equal(rowCount, 4n);
  assert.equal(provider.columns[0].nullable, true);
  b.reads.length = 0;
  const scan = provider.scan({ columns: provider.columns });
  const batch = (await scan.next()).value;
  assert.equal(batch.rowCount, 2);
  assert.deepEqual(b.reads, []);
  await scan.return();
  const result = await query(provider, 'SELECT at_time, id FROM events');
  assert.deepEqual(result.rows, [
    [timestamp(-5000n), 5], [null, 3], [timestamp(1001n), 2], [timestamp(-1n), null],
  ]);
});

test('SQL projection skips the large payload and count(*) uses only validated metadata', async () => {
  const bytes = writeParquet([...ids, { name: 'payload', type: 'binary' }], [
    { id: 4, payload: new Uint8Array(512 * 1024) },
  ], { compression: 'uncompressed' });
  const file = range(bytes);
  const { provider } = await openParquet([file], context({ maxWorkingMemoryBytes: 1024 * 1024 }));
  const readBytes = () => file.reads.reduce((sum, read) => sum + read.length, 0);
  const metadata = readBytes();
  assert.ok(metadata < 8192);
  assert.deepEqual((await query(provider, 'SELECT count(*) FROM events')).rows, [[1n]]);
  assert.equal(readBytes(), metadata);
  assert.deepEqual((await query(provider, 'SELECT id FROM events')).rows, [[4]]);
  assert.ok(readBytes() < bytes.length / 8);
  await assert.rejects(query(provider, 'SELECT payload FROM events'), /limit|memory/i);
  assert.ok(file.reads.every(({ length }) => length <= 1024 * 1024 / 4));
});

test('compressed strings respect the decoded output batch budget', async () => {
  const body = 'x'.repeat(200);
  const file = range(writeParquet([{ name: 'msg', type: 'string' }],
    Array.from({ length: 700 }, () => ({ msg: body })), { pageRowLimit: 50, compression: 'snappy' }));
  const maxWorkingMemoryBytes = 1024 * 1024;
  const { provider } = await openParquet([file], context({ maxWorkingMemoryBytes }));
  let total = 0;
  for await (const { vectors, rowCount } of provider.scan({ columns: provider.columns })) {
    assert.equal(vectors[0].get(0), body);
    assert.ok(rowCount * body.length * 2 <= maxWorkingMemoryBytes / 4);
    total += rowCount;
  }
  assert.equal(total, 700);
});

test('projected and metadata-only batches stay bounded and observe cancellation', async () => {
  const { provider } = await openParquet([fileOf(1, 2, 3, 4, 5)], context({ maxScannedRows: 2 }));
  for (const columns of [provider.columns, []]) {
    const lengths = [];
    for await (const batch of provider.scan({ columns })) {
      assert.equal(batch.vectors.length, columns.length);
      lengths.push(batch.rowCount);
    }
    assert.deepEqual(lengths, [2, 2, 1]);
    const controller = new AbortController();
    const scan = provider.scan({ columns, signal: controller.signal });
    await scan.next();
    controller.abort(new Error('cancel read'));
    await assert.rejects(scan.next(), /cancel read/);
  }
  const controller = new AbortController();
  const file = fileOf(1);
  controller.abort(new Error('cancel open'));
  await assert.rejects(openParquet([file], context({ signal: controller.signal })), /cancel open/);
  assert.deepEqual(file.reads, []);
});

test('opening validates every file, declared row counts and types, including empty files', async () => {
  await assert.rejects(openParquet([], context()), /at least one file/);
  await assert.rejects(openParquet([range(new Uint8Array(32))], context()), /parquet/i);
  const a = fileOf(1, 2);
  await assert.rejects(openParquet([a, { ...fileOf(), expectedRows: 1 }], context()), /receipt/);
  const wrong = range(writeParquet([{ name: 'id', type: 'string' }], []));
  await assert.rejects(openParquet([a, wrong], context()), /incompatible schemas/);
  const nested = range(writeParquet([{ name: 'ids', type: { type: 'list', element: 'int' } }], [{ ids: [1] }]));
  await assert.rejects(openParquet([nested], context()), /Unsupported Parquet/);
  const ambiguous = range(writeParquet([...ids, { name: 'ID', type: 'int' }], []));
  await assert.rejects(openParquet([ambiguous], context()), /unique/);
  const price = scale => range(writeParquet([{ name: 'n', type: `decimal(10,${scale})` }], []));
  await assert.rejects(openParquet([price(1), price(2)], context()), /incompatible schemas/);
  const wide = range(writeParquet(Array.from({ length: 100 }, (_, i) => ({ name: 'c' + i, type: 'int' })), []));
  await assert.rejects(openParquet([wide], context({ maxWorkingMemoryBytes: 1024 })), /limit/i);
  assert.ok(wide.reads.every(({ length }) => length <= 256));
});
