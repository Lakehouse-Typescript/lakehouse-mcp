import assert from 'node:assert/strict';
import test from 'node:test';
import {
  Table, decimal as arrowDecimal, field, list, schema, tableFromArrays, tableFromIPC,
  tableToIPC, timestamp as arrowTimestamp, vectorFromArray,
} from 'arrow-typescript';
import { SqlSession, binary, date, decimal, time, timestamp } from 'iceberg-sql';
import { encodeArrow, openArrow } from '../dist/datasets/arrow.js';
import { ResponseSizeError } from '../dist/error-definitions.js';

const budget = 1024 * 1024;
const context = {
  maxWorkingMemoryBytes: budget, maxScannedRows: 100, signal: new AbortController().signal,
};

function file(bytes, observe = () => {}) {
  return {
    size: bytes.length,
    async read(offset, length, signal) {
      observe(offset, length, signal);
      return bytes.subarray(offset, offset + length);
    },
  };
}

async function query(provider, sql) {
  const session = new SqlSession({ access: 'restricted' });
  session.register('events', provider);
  const result = await session.stream(sql);
  return Array.fromAsync(result.rows);
}

const types = [
  'integer', 'bigint', 'boolean', 'double', 'string', 'date', 'time', 'timestamp', 'timestamptz',
  'decimal', 'binary', 'unknown',
];
const columns = types.map((type, index) => ({ key: 'col' + index, type }));

test('Arrow SQL output round trips exact scalar values and typed nulls through streams and files', async () => {
  const rows = [
    [
      -2147483648, 9223372036854775807n, false, 1.25, 'café 🍰', date(-1), time(123456n),
      timestamp(-123456789n), timestamp(123456789n, true), decimal(-102n, 2),
      binary(Uint8Array.of(0, 255, 40)), null,
    ],
    columns.map(() => null),
  ];
  const stream = encodeArrow(columns, rows, budget);
  const table = tableFromIPC(stream);
  assert.equal(table.getChild('col1').get(0), rows[0][1]);
  assert.deepEqual(table.getChild('col8').type, arrowTimestamp('ns', 'UTC'));
  assert.deepEqual(table.getChild('col9').type, arrowDecimal(38, 2));
  const ipcFile = tableToIPC(table, 'file', { compression: 'lz4', dictionaryColumns: ['col4'] });
  const { provider, rowCount } = await openArrow([
    { ...file(stream), expectedRows: 2 }, { ...file(ipcFile), expectedRows: 2 },
  ], context);
  assert.equal(rowCount, 4n);
  assert.deepEqual(provider.columns.map(({ type }) => type), types);
  assert.deepEqual(await query(provider, 'select * from events'), [...rows, ...rows]);
  assert.deepEqual(await query(provider, 'select col4, col1 from events where col2 = false'),
    [['café 🍰', rows[0][1]], ['café 🍰', rows[0][1]]]);
});

test('empty results and schema-only IPC streams and files retain the declared types', async () => {
  const bytes = encodeArrow(columns, [], budget);
  const table = tableFromIPC(bytes);
  assert.equal(table.numRows, 0);
  const empty = new Table(table.schema, []);
  const files = [bytes, tableToIPC(empty, 'stream'), tableToIPC(empty, 'file')];
  const { provider, rowCount } = await openArrow(files.map((input) => file(input)), context);
  assert.equal(rowCount, 0n);
  assert.deepEqual(provider.columns.map(({ type }) => type), types);
  assert.deepEqual(await query(provider, 'select count(*) from events'), [[0n]]);
});

test('ranged reads skip unselected file payloads and count scans reuse the validated row count', async () => {
  const bytes = tableToIPC(tableFromArrays({
    id: Int32Array.of(3, 4, 5), body: ['x'.repeat(120000), null, null], active: [true, false, false],
  }), 'file');
  let reads = 0;
  const input = file(bytes, (offset, length) => {
    reads++;
    assert.ok(offset > 110000 || offset + length < 10000);
  });
  const { provider } = await openArrow([input], { ...context, maxScannedRows: 2, maxWorkingMemoryBytes: 16384 });
  const opened = reads;
  assert.equal(opened, 4); // Magic, trailer, footer and one batch header.
  assert.deepEqual(await query(provider, 'select count(*) from events'), [[3n]]);
  assert.equal(reads, opened);
  const batches = await Array.fromAsync(provider.scan({ columns: [provider.columns[2], provider.columns[0]] }));
  assert.deepEqual(batches.map(({ rowCount }) => rowCount), [2, 1]);
  assert.deepEqual(batches.map(({ vectors }) => vectors.map((v) => v.get(0))), [[true, 3], [false, 5]]);
  await assert.rejects(Array.fromAsync(provider.scan({ columns: [provider.columns[1]] })), /limit/);
});

test('large IPC streams read in chunks across multiple record batches', async () => {
  const table = tableFromArrays({ body: ['€'.repeat(30_000)] });
  const bytes = tableToIPC(table.concat(table), 'stream');
  const input = file(bytes, (_offset, length) => assert.ok(length <= 65536));
  const { provider, rowCount } = await openArrow([input], context);
  assert.equal(rowCount, 2n);
  const rows = await query(provider, 'select body from events');
  assert.deepEqual(rows, [['€'.repeat(30_000)], ['€'.repeat(30_000)]]);
});

test('unsigned integers, dates, time and timestamps keep exact SQL units', async () => {
  const bytes = tableToIPC(tableFromArrays({
    wide: BigUint64Array.of(18446744073709551615n), narrow: Uint32Array.of(4294967295),
    d: vectorFromArray([-86400000n], 'date64'),
    t: vectorFromArray([100], { kind: 'time', unit: 'ms' }),
    z: vectorFromArray([-2n], arrowTimestamp('s', 'Europe/Berlin')),
    fixed: vectorFromArray([Uint8Array.of(1, 2)], { kind: 'fixedSizeBinary', byteWidth: 2 }),
  }));
  const { provider } = await openArrow([file(bytes)], context);
  assert.deepEqual(await query(provider, 'select * from events'), [[
    decimal(18446744073709551615n), 4294967295n, date(-1), time(100000n), timestamp(-2000000000n, true),
    binary(Uint8Array.of(1, 2)),
  ]]);
});

test('writer keeps common decimal scale and falls back to exact microseconds for far dates', () => {
  const selected = [{ key: 'amount', type: 'decimal' }, { key: 'ts', type: 'timestamp' }];
  const far = timestamp('2500-01-01 00:00:00.000001');
  const rows = [[decimal(42n), far], [decimal(1n, 3), timestamp(-1000n)]];
  const table = tableFromIPC(encodeArrow(selected, rows, budget));
  assert.deepEqual(table.getChild('amount').type, arrowDecimal(38, 3));
  assert.equal(table.getChild('amount').get(0), 42000n);
  assert.deepEqual(table.getChild('ts').type, arrowTimestamp('us'));
  assert.equal(table.getChild('ts').get(0), far.epochNanoseconds / 1000n);
  assert.throws(() => encodeArrow(selected, [...rows, [null, timestamp(1n)]], budget), /precision/);
});

test('reader rejects schema changes, case-ambiguous names, mismatched receipts and malformed data', async () => {
  const data = file(tableToIPC(tableFromArrays({ id: Int32Array.of(1) })));
  const other = file(tableToIPC(tableFromArrays({ id: ['one'] })));
  await assert.rejects(openArrow([data, other], context), /same schema/);
  await assert.rejects(openArrow([data, { ...data, expectedRows: 2 }], context), /publication receipt/);
  const ambiguous = file(tableToIPC(tableFromArrays({ id: [1], ID: [2] })));
  await assert.rejects(openArrow([ambiguous], context), /unique ignoring case/);
  const nested = new Table(schema([field('xs', list('int32'))]), []);
  await assert.rejects(openArrow([file(tableToIPC(nested))], context), /Unsupported Arrow dataset type/);
  await assert.rejects(openArrow([{ ...data, read: async () => new Uint8Array(0) }], context), /Incomplete/);
  await assert.rejects(openArrow([], context), /at least one file/);
  const broken = tableToIPC(tableFromArrays({ id: Int32Array.of(1) })).slice(0, -9);
  await assert.rejects(openArrow([file(broken)], context), /truncated stream/);
});

test('Arrow dates and times fail explicitly on a lossy conversion', async () => {
  const bytes = tableToIPC(tableFromArrays({
    d: vectorFromArray([123n], 'date64'), t: vectorFromArray([123n], { kind: 'time', unit: 'ns' }),
  }));
  const { provider } = await openArrow([file(bytes)], context);
  await assert.rejects(query(provider, 'select d from events'), /whole days/);
  await assert.rejects(query(provider, 'select t from events'), /microsecond precision/);
});

test('abort signals stop metadata and projected range reads', async () => {
  const bytes = tableToIPC(tableFromArrays({ id: [1, 2] }), 'file');
  const controller = new AbortController();
  const input = file(bytes, () => controller.abort(new Error('cancel opening')));
  await assert.rejects(openArrow([input], { ...context, signal: controller.signal }), /cancel opening/);
  const { provider } = await openArrow([file(bytes)], context);
  const signal = AbortSignal.abort(new Error('cancel scan'));
  await assert.rejects(Array.fromAsync(provider.scan({ columns: provider.columns, signal })), /cancel scan/);
  await assert.rejects(Array.fromAsync(provider.scan({ columns: [], signal })), /cancel scan/);
});

test('Arrow enforces memory and response limits and rejects unsupported output or coercion', async () => {
  const bytes = tableToIPC(tableFromArrays({ body: ['x'.repeat(8192)] }));
  await assert.rejects(openArrow([file(bytes)], { ...context, maxWorkingMemoryBytes: 4096 }), /limit/);
  const encoded = encodeArrow(columns, [], budget);
  assert.throws(() => encodeArrow(columns, [], encoded.byteLength - 1), ResponseSizeError);
  assert.deepEqual(encodeArrow(columns, [], encoded.byteLength), encoded);
  const encode = (type, value) => encodeArrow([{ key: 'x', type }], [[value]], 2048);
  assert.throws(() => encode('string', '€'.repeat(1024)), ResponseSizeError);
  assert.throws(() => encode('bigint', 9223372036854775808n), /out of range/);
  assert.throws(() => encode('bigint', 1), /bigint/);
  assert.throws(() => encode('decimal', decimal(1n, 39)), /scale/);
  assert.throws(() => encode('list', null), /Unsupported SQL type/);
  assert.throws(() => encode('unknown', 'payload'), /Expected null/);
  assert.throws(() => encodeArrow(columns, [[]], budget), /row width/);
});
