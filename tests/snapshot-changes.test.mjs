import assert from 'node:assert/strict';
import test from 'node:test';
import { checkChangeRange } from '../dist/snapshot-changes.js';

const signal = new AbortController().signal;
const limits = { maxScannedRows: 10, maxWorkingMemoryBytes: 1024 * 1024 };
function snapshot(id, extra) {
  return {
    'snapshot-id': id, 'parent-snapshot-id': id - 1n,
    summary: { 'total-records': '3', 'total-files-size': '1024', 'total-delete-files': '0', ...extra },
  };
}
const table = (...snapshots) => ({ metadata: { 'format-version': 2, snapshots } });

test('bounds change scans across each transition with complete summaries', () => {
  const s1 = snapshot(1n);
  const s2 = snapshot(2n);
  const s3 = snapshot(3n);
  checkChangeRange(table(s1, s2), 1n, 2n, limits, signal);
  assert.throws(() => checkChangeRange(table(s1, s2, s3), 1n, 3n, limits, signal), /row limit/);
  for (const extra of [
    { 'total-records': undefined }, { 'total-records': '0.5' },
    { 'total-files-size': '-1' }, { 'total-delete-files': '1' },
  ]) {
    assert.throws(() => checkChangeRange(table(s1, snapshot(2n, extra)), 1n, 2n, limits, signal), /Cannot bound/);
  }
  const deletes = snapshot(2n, { 'total-delete-files': '1', 'total-equality-deletes': '0', 'total-position-deletes': '7' });
  assert.throws(() => checkChangeRange(table(s1, deletes), 1n, 2n, limits, signal), /row limit/);
  const large = snapshot(2n, { 'total-files-size': '1048576' });
  assert.throws(() => checkChangeRange(table(s1, large), 1n, 2n, limits, signal), /memory/);
  assert.throws(() => checkChangeRange(table(s1, s2), 1n, 2n, limits, AbortSignal.abort()), /abort/i);
  assert.throws(() => checkChangeRange(table(s1, s3), 1n, 3n, limits, signal), /ancestor/);
  s2['parent-snapshot-id'] = 2n;
  assert.throws(() => checkChangeRange(table(s1, s2), 1n, 2n, limits, signal), /ancestor/);
});
