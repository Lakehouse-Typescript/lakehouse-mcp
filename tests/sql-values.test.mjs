import assert from 'node:assert/strict';
import test from 'node:test';
import { binary, date, decimal, time, timestamp } from 'iceberg-sql';
import { sqlJsonValue } from '../dist/sql-values.js';

test('formats nested SQL values without losing precision or map keys', () => {
  const value = {
    kind: 'struct',
    fields: {
      amount: decimal('123.450'),
      day: date(0),
      clock: time(3_723_400_000n),
      at: timestamp('2026-01-02T03:04:05.123456Z'),
      bytes: binary(new Uint8Array([0, 255])),
      items: { kind: 'list', elements: [9_007_199_254_740_993n, null, NaN, Infinity, -Infinity] },
      labels: { kind: 'map', entries: [[1n, 'one'], [2n, 'two']] },
    },
  };
  assert.deepEqual(sqlJsonValue(value), {
    amount: '123.450', day: '1970-01-01', clock: '01:02:03.4',
    at: '2026-01-02T03:04:05.123456Z',
    bytes: { encoding: 'base64', data: 'AP8=' },
    items: ['9007199254740993', null, 'NaN', 'Infinity', '-Infinity'],
    labels: { entries: [['1', 'one'], ['2', 'two']] },
  });
});

test('preserves spatial kinds, reference systems and WKB byte views in nested rows', () => {
  const hex = '0101000000000000000000f03f0000000000000040';
  const bytes = Buffer.from('ff' + hex + 'aa', 'hex').subarray(1, -1);
  const data = Buffer.from(hex, 'hex').toString('base64');
  const values = {
    kind: 'list',
    elements: [
      { kind: 'geometry', srid: 0, bytes },
      { kind: 'geography', srid: 4326, bytes },
      binary(bytes),
    ],
  };
  assert.deepEqual(sqlJsonValue(values), [
    { kind: 'geometry', srid: 0, encoding: 'wkb-base64', data },
    { kind: 'geography', srid: 4326, encoding: 'wkb-base64', data },
    { encoding: 'base64', data },
  ]);
});
