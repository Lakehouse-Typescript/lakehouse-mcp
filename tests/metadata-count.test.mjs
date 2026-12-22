import assert from 'node:assert/strict';
import test from 'node:test';
import { isWholeTableCount, metadataRowCount } from '../dist/metadata-count.js';

test('uses snapshot totals only when delete counts are known to be zero', () => {
  const snapshot = { 'snapshot-id': 1n, summary: { 'total-records': '100001', 'total-delete-files': '0' } };
  const table = { metadata: { 'format-version': 2, 'current-snapshot-id': 1n, snapshots: [snapshot] } };
  assert.equal(metadataRowCount(table, {}), 100001n);
  snapshot.summary['total-delete-files'] = '1';
  assert.equal(metadataRowCount(table, {}), undefined);
  delete snapshot.summary['total-delete-files'];
  assert.equal(metadataRowCount(table, {}), undefined);
  snapshot.summary['total-delete-files'] = '0';
  snapshot.summary['total-records'] = '9223372036854775808';
  assert.equal(metadataRowCount(table, {}), undefined);
});

test('recognizes only an unfiltered whole-table count', () => {
  assert.equal(isWholeTableCount('SELECT COUNT(*) AS n FROM lakehouse_table;'), true);
  assert.equal(isWholeTableCount('select count(*) from lakehouse_table'), true);
  for (const sql of [
    'SELECT COUNT(*) FROM lakehouse_table WHERE id > 1',
    'SELECT COUNT(*) FROM lakehouse_table LIMIT 0',
    'SELECT COUNT(id) FROM lakehouse_table',
    'SELECT COUNT(*) FROM other_table',
    'SELECT COUNT(*) FROM lakehouse_table; SELECT 1',
  ]) assert.equal(isWholeTableCount(sql), false, sql);
});
