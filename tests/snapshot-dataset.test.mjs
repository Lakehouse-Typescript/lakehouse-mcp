import assert from 'node:assert/strict';
import test from 'node:test';
import { tableFromArrays, tableToIPC } from 'arrow-typescript';
import { snapshotDataset } from 'lakehouse-mcp';
import { datasetRegistry } from '../dist/datasets/registry.js';

const bytes = tableToIPC(tableFromArrays({ n: [1n, 2n] }), 'file');
const part = {
  store: 's3://example/private/', path: 'data.arrow', size: bytes.length, version: 'null', etag: '"first"',
};
const context = {
  signal: new AbortController().signal, maxWorkingMemoryBytes: 1024 * 1024, maxScannedRows: 16,
};

function source(onClose, readRange) {
  return {
    size: bytes.length, close: onClose,
    readRange: readRange ?? (async (offset, length) => bytes.subarray(offset, offset + length)),
  };
}

test('pinned storage receipts have stable versions and bind in order even if the caller mutates the array', async () => {
  const opened = [];
  let closes = 0;
  const reader = {
    openSnapshot(receipt, { signal }) {
      assert.equal(signal, context.signal);
      assert.ok(Object.isFrozen(receipt));
      opened.push(receipt.path);
      return source(() => closes++);
    },
  };
  const receipts = [{ ...part }, { ...part, path: 'next.arrow' }];
  const dataset = snapshotDataset('daily', 'arrow', reader, receipts);
  const reversed = snapshotDataset('daily', 'arrow', reader, [...receipts].reverse());
  const reloaded = snapshotDataset('daily', 'arrow', reader, receipts.map(x => ({ path: x.path, ...x, extra: 42 })));
  receipts[0].path = 'edited';
  receipts.pop();
  assert.deepEqual(opened, []);
  const registry = datasetRegistry([dataset]);
  const selection = { dataset: 'daily' };
  const version = await registry.withDataset(selection, context, async view => {
    assert.equal(view.rowCount, 4n);
    assert.equal(view.fileCount, 2);
    return view.version;
  });
  assert.deepEqual(opened, ['data.arrow', 'next.arrow']);
  assert.equal(closes, 2);
  for (const [input, equal] of [[reloaded, true], [reversed, false]]) {
    const view = await input.open(context);
    assert.equal(view.version === version, equal);
    await view.close();
  }
  assert.equal(closes, 6);
  await assert.rejects(registry.withDataset({ ...selection, version: 'old' }, context, assert.fail), /version changed/);
  assert.equal(closes, 8);
});

test('opening failure and cancellation release every acquired handle and keep storage details private', async () => {
  for (const mode of ['throw', 'size', 'abort']) {
    const controller = new AbortController();
    let opens = 0, closes = 0;
    const reader = {
      async openSnapshot() {
        if (++opens === 2) {
          if (mode === 'throw') {
            throw new Error(part.store);
          }
          if (mode === 'abort') {
            controller.abort(new Error('interrupted'));
          }
          return { ...source(() => closes++), size: 1 };
        }
        return source(() => closes++);
      },
    };
    const dataset = snapshotDataset('daily', 'arrow', reader, [part, part]);
    await assert.rejects(dataset.open({ ...context, signal: controller.signal }), error =>
      mode === 'abort' ? error === controller.signal.reason : /Unable to open/.test(error.message) && !error.message.includes(part.store));
    assert.equal(closes, mode === 'throw' ? 1 : 2);
  }
});

test('range reads enforce exact byte counts, signal propagation, budgets and private errors', async () => {
  const controller = new AbortController();
  let reads = 0;
  const reader = {
    openSnapshot() {
      return source(undefined, async (at, length, signal) => {
        reads++;
        assert.equal(at, 0);
        assert.equal(length, 8);
        if (reads === 1) {
          return new Uint8Array(7);
        }
        if (reads === 2) {
          throw new Error(part.path);
        }
        controller.abort(new Error('cancel preview'));
        signal.throwIfAborted();
      });
    },
  };
  const dataset = snapshotDataset('daily', 'arrow', reader, [part]);
  const opened = await dataset.open(context);
  const [file] = opened.files;
  await assert.rejects(file.read(1, file.size), /range/);
  assert.equal(reads, 0);
  await assert.rejects(file.read(0, 8), /pinned storage snapshot/);
  await assert.rejects(file.read(0, 8), error => !error.message.includes(part.path));
  await assert.rejects(file.read(0, 8, controller.signal), error => error === controller.signal.reason);
  await opened.close();
});

test('registration requires an immutable version or strong ETag', () => {
  for (const bad of [
    [], Array(257).fill(part), [{ ...part, etag: null }], [{ ...part, version: null, etag: 'W/"weak"' }],
    [{ ...part, size: -1 }], [{ ...part, version: undefined }], [{ ...part, path: '' }],
  ]) {
    assert.throws(() => snapshotDataset('daily', 'arrow', {}, bad), /storage snapshot/);
  }
});
