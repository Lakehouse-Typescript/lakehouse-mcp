import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rename, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { loadDatasets } from '../dist/datasets/files.js';

const context = (signal = new AbortController().signal) => ({
  signal, maxWorkingMemoryBytes: 1024, maxScannedRows: 50,
});
const raw = { name: 'daily-sales', format: 'parquet', description: 'Daily sales' };
const json = (path, value) => writeFile(path, JSON.stringify(value));
const part = {
  type: 'omnigent.artifact', format: 'parquet', rows: 17, size: 10, eTag: '"v1"',
  uri: 'seaweedfs:///sales/%E6%9D%B1%E4%BA%AC%20%23%2B.parquet', callId: 'one',
};

async function fixture(t) {
  const directory = await mkdtemp(join(tmpdir(), 'dataset-manifest-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const manifest = join(directory, 'files.json');
  const receipts = join(directory, 'receipts.json');
  return {
    directory, manifest, receipts,
    async load(definition) {
      await json(manifest, { datasets: [definition] });
      return (await loadDatasets(manifest))[0];
    },
    async remote(filerUrl, files = [part]) {
      await json(receipts, files);
      return this.load({ ...raw, receipts: 'receipts.json', filerUrl });
    },
  };
}

async function serve(t, respond) {
  const server = createServer(respond);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    server.closeAllConnections();
    return new Promise((resolve) => server.close(resolve));
  });
  return 'http://127.0.0.1:' + server.address().port + '/filer/';
}

test('opens ordered local paths relative to the operator manifest, tracking replacements', async (t) => {
  const { directory, load } = await fixture(t);
  const first = join(directory, 'a.arrow');
  const second = join(directory, 'b.arrow');
  await writeFile(first, 'abcde');
  await writeFile(second, 'xy');
  const dataset = await load({ ...raw, format: 'arrow', files: ['b.arrow', first] });
  const a = await dataset.open(context());
  const b = await dataset.open(context());
  t.after(() => Promise.all([a.close(), b.close()]));
  assert.equal(a.version, b.version);
  assert.equal(a.files[0].size, 2);
  assert.deepEqual(await a.files[1].read(1, 3), new Uint8Array([98, 99, 100]));
  await b.close();
  await assert.rejects(b.files[0].read(0, 1), /could not be read/);
  await writeFile(join(directory, 'new'), 'ABCDE');
  await rename(join(directory, 'new'), first);
  await assert.rejects(a.files[1].read(1, 3), /changed/);
  const c = await dataset.open(context());
  t.after(() => c.close());
  assert.notEqual(c.version, a.version);
  assert.deepEqual(await c.files[1].read(1, 3), new Uint8Array([66, 67, 68]));
  await writeFile(second, 'more');
  await assert.rejects(c.files[0].read(0, 1), /changed/);
});

test('manifest errors are bounded and private, including partial opens', async (t) => {
  const { directory, load, manifest } = await fixture(t);
  const secret = 'private-operator-file';
  await writeFile(manifest, '{' + secret);
  await assert.rejects(loadDatasets(manifest), (error) => !error.message.includes(secret));
  await writeFile(manifest, Buffer.alloc(4 * 1024 * 1024 + 1));
  await assert.rejects(loadDatasets(manifest), /4 MiB/);
  const files = ['files.json'];
  for (const invalid of [
    { ...raw, files: [] }, { ...raw, files, fetch: true }, { ...raw, files: Array(257).fill('file') },
    { ...raw, name: 'a/b', files }, { ...raw, format: 'csv', files }, { ...raw, files, receipts: 'x' },
  ]) {
    await assert.rejects(load(invalid), /Invalid dataset manifest/);
  }
  const absent = await load({ ...raw, files: [...files, secret] });
  await assert.rejects(absent.open(context()), (error) =>
    /local dataset/.test(error.message) && !error.message.includes(directory) && !error.message.includes(secret));
  const directorySource = await load({ ...raw, files: ['.'] });
  await assert.rejects(directorySource.open(context()), /local dataset/);
});

test('fetches only pinned byte ranges and preserves a filer base path and receipt row count', async (t) => {
  const source = await fixture(t);
  const requests = [];
  const base = await serve(t, (req, res) => {
    requests.push([req.method, req.url, req.headers.range, req.headers['if-match']]);
    res.writeHead(206, { 'Content-Range': 'bytes 4-6/10', ETag: '"v1"' });
    res.write('45');
    res.end('6');
  });
  const data = await source.remote(base);
  const view = await data.open(context());
  assert.equal(view.files[0].expectedRows, 17);
  assert.equal((await data.open(context())).version, view.version);
  assert.equal((await view.files[0].read(10, 0)).length, 0);
  assert.equal(requests.length, 0);
  assert.deepEqual(await view.files[0].read(4, 3), new Uint8Array([52, 53, 54]));
  assert.deepEqual(requests, [['GET', '/filer/sales/%E6%9D%B1%E4%BA%AC%20%23%2B.parquet', 'bytes=4-6', '"v1"']]);
  const changed = await source.remote(base, [{ ...part, eTag: '"v2"' }]);
  const next = await changed.open(context());
  assert.notEqual(view.version, next.version);
  await assert.rejects(next.files[0].read(4, 3), /pinned SeaweedFS version/);
  assert.equal(requests.at(-1)[3], '"v2"');
});

test('validates the filer address and canonical file references at startup', async (t) => {
  const source = await fixture(t);
  const url = 'https://storage.example.org/prefix';
  for (const invalid of [
    'https://host.example/?param=value', 'http://other.org', 'https://user@host.example',
    'https://example.org/#file', 'file:///foo', 'anonymous',
  ]) {
    await assert.rejects(source.remote(invalid), /SeaweedFS HTTPS/);
  }
  for (const uri of [
    'file:///report', 'seaweedfs://other/report', 'seaweedfs:///a%2Fb', 'seaweedfs:///./file',
    'seaweedfs:///a%00b', 'seaweedfs:///a?b', 'seaweedfs:///a//b', 'seaweedfs:///x%2', 'seaweedfs:///a%5Cb',
  ]) {
    await assert.rejects(source.remote(url, [{ ...part, uri }]), /canonical filer/);
  }
  for (const bad of [
    { size: 2 ** 53 }, { size: -1 }, { eTag: '*' }, { eTag: 'W/"v1"' }, { eTag: '""\r' },
    { rows: -1 }, { rows: 2.5 }, { format: 'arrow' }, { sha256: 'abc' },
  ]) {
    await assert.rejects(source.remote(url, [{ ...part, ...bad }]), /matching file receipts/);
  }
  await assert.rejects(source.remote(url, []), /matching file receipts/);
  await assert.rejects(source.remote(url, Array(257).fill(part)), /matching file receipts/);
});

test('rejects stale, excessive, truncated, encoded and misdirected ranges', async (t) => {
  const source = await fixture(t);
  let attempt = 0;
  const scenarios = [
    [412, {}, 'private details'], [200, {}, '01'], [206, { ETag: '"v2"' }, '01'],
    [206, { 'Content-Range': 'bytes 1-2/10' }, '12'], [206, { 'Content-Range': 'bytes 0-1/11' }, '01'],
    [206, { 'Content-Encoding': 'gzip' }, '01'], [206, {}, '0'], [206, {}, '0123'],
    [302, { Location: '/unexpected' }, ''],
  ];
  const base = await serve(t, (_req, res) => {
    const [code, headers, body] = scenarios[attempt++] ?? [500, {}, 'extra request'];
    res.writeHead(code, { 'Content-Range': 'bytes 0-1/10', ETag: '"v1"', ...headers });
    res.write(body);
    res.end();
  });
  const data = await source.remote(base);
  const view = await data.open(context());
  for (const _scenario of scenarios) {
    await assert.rejects(view.files[0].read(0, 2), (error) =>
      /pinned SeaweedFS/.test(error.message) && !error.message.includes(base) && !error.message.includes('private'));
  }
  assert.equal(attempt, scenarios.length);
});

test('both source types respect range limits and cancellation before I/O', async (t) => {
  const source = await fixture(t);
  await writeFile(join(source.directory, 'large'), Buffer.alloc(2048));
  for (const dataset of [
    await source.load({ ...raw, files: ['large'] }),
    await source.remote('https://storage.example.org', [{ ...part, size: 2048 }]),
  ]) {
    await assert.rejects(dataset.open(context(AbortSignal.abort())), { name: 'AbortError' });
    const abort = new AbortController();
    const view = await dataset.open(context(abort.signal));
    t.after(() => view.close?.());
    const [file] = view.files;
    for (const [offset, length] of [[-1, 0], [0, -1], [1, 0.5], [2048, 1], [1, 1025]]) {
      await assert.rejects(file.read(offset, length), RangeError);
    }
    await assert.rejects(file.read(0, 1, AbortSignal.abort()), { name: 'AbortError' });
    abort.abort();
    await assert.rejects(file.read(0, 1), { name: 'AbortError' });
  }
});

test('cancels a remote body while waiting for its final bytes', { timeout: 5000 }, async (t) => {
  const source = await fixture(t);
  let arrived;
  const started = new Promise((resolve) => { arrived = resolve; });
  const base = await serve(t, (_req, res) => {
    res.writeHead(206, { 'Content-Range': 'bytes 1-2/10', ETag: '"v1"' });
    res.write('1');
    arrived();
  });
  const controller = new AbortController();
  const dataset = await source.remote(base);
  const view = await dataset.open(context());
  const reading = view.files[0].read(1, 2, controller.signal);
  await started;
  controller.abort();
  await assert.rejects(reading, { name: 'AbortError' });
});
