import assert from 'node:assert/strict';
import test from 'node:test';
import { ResponseSizeError, successResult } from '../dist/format.js';
import { pageResult } from '../dist/pagination.js';

const options = { field: 'rows', offset: 0, limit: 100, signal: new AbortController().signal };

async function* stream(rows) {
  yield* rows;
}

test('fits the longest prefix including escaped text, byte values and offset digits', async () => {
  const rows = Array.from({ length: 13 }, (_, i) => ({
    id: 9_007_199_254_740_993n + BigInt(i),
    text: '東京🚀\n"quoted"',
    bytes: new Uint8Array([i, 255]),
  }));
  const page = (count) => successResult({
    rows: rows.slice(0, count), count, nextOffset: count === rows.length ? null : count,
  }, 100_000);
  for (const count of [1, 9, 10, 13]) {
    const expected = page(count);
    const maxBytes = Buffer.byteLength(JSON.stringify(expected));
    assert.deepEqual(await pageResult(stream(rows), { ...options, maxBytes }), expected);
    const smaller = pageResult(stream(rows), { ...options, maxBytes: maxBytes - 1 });
    if (count === 1) await assert.rejects(smaller, ResponseSizeError);
    else assert.deepEqual(await smaller, page(count - 1));
  }
});

test('stops at a large entry and never skips it when resuming', async () => {
  let closed = false;
  async function* rows() {
    try {
      yield 'first';
      yield 'x'.repeat(1024);
      assert.fail('read past an oversized row');
    } finally {
      closed = true;
    }
  }
  const first = await pageResult(rows(), { ...options, maxBytes: 1024 });
  assert.equal(closed, true);
  assert.deepEqual(first.structuredContent, { rows: ['first'], count: 1, nextOffset: 1 });
  await assert.rejects(pageResult(rows(), { ...options, offset: 1, maxBytes: 1024 }), ResponseSizeError);
});

test('an offset past the end returns an empty final page', async () => {
  const result = await pageResult(stream(['only']), { ...options, offset: 2, maxBytes: 1024 });
  assert.deepEqual(result.structuredContent, { rows: [], count: 0, nextOffset: null });
});
