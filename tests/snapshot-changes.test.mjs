import assert from 'node:assert/strict';
import test from 'node:test';
import { checkChangeRange, scanChangeRange } from '../dist/snapshot-changes.js';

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

test('validates append lineage and falls back for mixed or inconsistent summaries', () => {
  const a = snapshot(1n, { 'total-records': '50000' });
  const b = snapshot(2n, { operation: 'append', 'added-records': '1', 'added-files-size': '100',
    'total-records': '50001', 'total-files-size': '1124' });
  const c = snapshot(3n, { operation: 'append', 'added-records': '1', 'added-files-size': '100',
    'total-records': '50002', 'total-files-size': '1224' });
  assert.deepEqual(checkChangeRange(table(a, b, c), 1n, 3n, limits, signal).map(step => step.to), [2n, 3n]);
  assert.throws(() => checkChangeRange(table(b, c), 1n, 3n, limits, signal), /retained/);
  assert.throws(() => checkChangeRange(table(a, c), 1n, 3n, limits, signal), /ancestor/);
  assert.throws(() => checkChangeRange(table(a, b, c), 1n, 3n, { ...limits, maxScannedRows: 1 }, signal), /row limit/);
  for (const extra of [
    { operation: 'overwrite' }, { 'added-records': '0' }, { 'added-files-size': undefined },
    { 'removed-position-deletes': '1' }, { 'added-equality-delete-files': '1' }, { 'added-dvs': '1' },
  ]) {
    assert.throws(() => checkChangeRange(table(a, b, { ...c, summary: { ...c.summary, ...extra } }), 1n, 3n, limits, signal), /row limit/);
  }
});

test('keeps append ordinals, handles lookahead, and rejects incorrect record counts', async () => {
  const id = { namespace: ['shop'], name: 'orders' };
  const calls = [];
  const catalog = {
    async *scanAppends(tableId, options) {
      assert.deepEqual(tableId, id);
      assert.equal(options.planning, 'client');
      assert.deepEqual(options.columns, [['id']]);
      calls.push([options.fromSnapshotExclusive, options.toSnapshot, options.limit]);
      yield { id: options.toSnapshot };
    },
  };
  const steps = [{ from: 1n, to: 2n, records: 1n }, { from: 2n, to: 3n, records: 1n }];
  const read = (limit) => Array.fromAsync(scanChangeRange(catalog, id, 1n, 3n, steps, ['id'], ['id'], limit, 4096, signal));
  assert.deepEqual((await read(2)).map(({ ordinal, snapshotId }) => [ordinal, snapshotId]), [[0, 2n], [1, 3n]]);
  assert.deepEqual(calls, [[1n, 2n, 2], [2n, 3n, 1]]);
  steps[0].records = 2n;
  await assert.rejects(read(3), /Incomplete append/);
  steps[0].records = 0n;
  await assert.rejects(read(3), /exceeds/);
});
