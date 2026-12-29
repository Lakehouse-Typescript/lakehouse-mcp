import assert from 'node:assert/strict';
import test from 'node:test';
import {
  errorResult,
  ResponseRows,
  ResponseSizeError,
  safeErrorMessage,
  successResult,
} from '../dist/format.js';

test('tool results convert Iceberg values into JSON-safe values', () => {
  const cyclic = { label: 'cycle' };
  cyclic.self = cyclic;
  const result = successResult({
    integer: 9_007_199_254_740_993n,
    bytes: new Uint8Array([0, 255]),
    date: new Date('2026-01-02T03:04:05.000Z'),
    notANumber: Number.NaN,
    missing: undefined,
    map: new Map([['region', 'west']]),
    set: new Set(['read', 'list']),
    cyclic,
  }, 100_000);

  assert.deepEqual(result.structuredContent, {
    integer: '9007199254740993',
    bytes: { encoding: 'base64', data: 'AP8=' },
    date: '2026-01-02T03:04:05.000Z',
    notANumber: 'NaN',
    missing: null,
    map: { entries: [['region', 'west']] },
    set: ['read', 'list'],
    cyclic: { label: 'cycle', self: '[Circular]' },
  });
  assert.equal(result.content[0].text, JSON.stringify(result.structuredContent, null, 2));
});

test('streams normalized rows with exact UTF-8 and final response budgets', () => {
  const item = { label: '北', ref: 9007199254740993n, reading: NaN };
  const expected = { label: '北', ref: '9007199254740993', reading: 'NaN' };
  const rows = new ResponseRows(Buffer.byteLength(JSON.stringify(expected)));
  rows.push(item);
  item.label = '南';
  assert.throws(() => rows.push({}), ResponseSizeError);
  assert.equal(rows.length, 1);
  const buffered = successResult({ rows: [expected] }, 10000);
  const bytes = Buffer.byteLength(JSON.stringify(buffered));
  assert.deepEqual(successResult({ rows }, bytes), buffered);
  assert.throws(() => successResult({ rows }, bytes - 1), ResponseSizeError);
});

test('tool results reject payloads that exceed the response budget', () => {
  assert.throws(
    () => successResult({ payload: 'too large' }, 1),
    ResponseSizeError,
  );
});

test('error messages redact configured secrets before returning them to an MCP client', () => {
  const error = new Error('Request failed with token secret-value');

  assert.equal(
    safeErrorMessage(error, ['secret-value']),
    'Error: Request failed with token [redacted]',
  );

  const result = errorResult(error, ['secret-value'], 1_024);
  assert.equal(result.isError, true);
  assert.doesNotMatch(result.content[0].text, /secret-value/);
  assert.match(result.content[0].text, /\[redacted\]/);
});

test('error results fit the configured response budget', () => {
  const result = errorResult(new Error('x'.repeat(10_000)), [], 1_024);

  assert.equal(result.isError, true);
  assert.ok(Buffer.byteLength(JSON.stringify(result), 'utf8') <= 1_024);
});
