import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtemp, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { Client, InMemoryTransport } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import { tableFromArrays, tableFromIPC, tableToIPC } from 'arrow-typescript';
import { writeParquet } from 'parquet-typescript';
import { bufferDataset, createServer, loadDatasetConfig, seaweedDataset } from 'lakehouse-mcp';

const cli = fileURLToPath(new URL('../dist/index.js', import.meta.url));
const id = 9007199254740993n;
const ids = [id, id + 1n, id + 2n];
const sales = () => writeParquet([
  { name: 'id', type: 'long', required: true }, { name: 'store', type: 'string' },
], ids.map((id, i) => ({ id, store: ['東京', null, 'Oslo'][i] })));
const amounts = () => tableToIPC(tableFromArrays({ id: ids, cents: [37, 99, 10] }), 'file');
const joinSql = 'SELECT a.id, b.cents FROM lakehouse_table a JOIN lakehouse_second b ON a.id = b.id ORDER BY a.id';
const clientInfo = { name: 'dataset-tests', version: '1' };

function tools(client) {
  return {
    async call(name, args = {}) {
      const result = await client.callTool({ name, arguments: args });
      assert.ok(!result.isError, JSON.stringify(result.content));
      const data = result.structuredContent;
      if (data.arrow) {
        assert.equal(data.arrow.mimeType, 'application/vnd.apache.arrow.stream');
        assert.equal(data.arrow.encoding, 'base64');
        assert.equal(data.rows, undefined);
        assert.ok(!result.content[0].text.includes(data.arrow.data));
        assert.match(result.content[0].text, /structuredContent.arrow.data/);
      }
      return data;
    },
    async fails(name, args, pattern) {
      const result = await client.callTool({ name, arguments: args });
      assert.equal(result.isError, true, JSON.stringify(result.content));
      assert.match(result.content[0].text, pattern);
    },
  };
}

async function embedded(t, datasets, environment = {}, limits) {
  const server = createServer(loadDatasetConfig(datasets, environment, limits));
  const client = new Client(clientInfo);
  const [a, b] = InMemoryTransport.createLinkedPair();
  t.after(async () => {
    await client.close();
    await server.close();
  });
  await server.connect(a);
  await client.connect(b);
  return tools(client);
}

async function start(t, args, env = {}) {
  const client = new Client(clientInfo);
  t.after(() => client.close());
  await client.connect(new StdioClientTransport({
    command: process.execPath, args: [cli, ...args], env, stderr: 'pipe',
  }));
  return { client, ...tools(client) };
}

function decode(result) {
  return tableFromIPC(Buffer.from(result.arrow.data, 'base64'));
}

test('dataset-only CLI advertises four read-only tools, pins pages and keeps locations private', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'named-datasets-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, 'private-file.parquet');
  const manifest = join(dir, 'datasets.json');
  await writeFile(file, sales());
  await writeFile(manifest, JSON.stringify({ datasets: [
    { name: 'sales', description: 'Daily sales', format: 'parquet', files: ['private-file.parquet'] },
    { name: 'later', format: 'arrow', files: ['coming-soon.arrow'] },
  ] }));
  const { client, call, fails } = await start(t, ['--datasets', manifest]);
  const { tools } = await client.listTools();
  assert.deepEqual(tools.map(tool => tool.name).sort(), ['describe_dataset', 'list_datasets', 'query_dataset', 'read_dataset']);
  assert.ok(tools.every(tool => tool.annotations.readOnlyHint && !tool.annotations.destructiveHint));
  const page = await call('list_datasets', { limit: 1 });
  assert.deepEqual(page.datasets, [{ name: 'sales', description: 'Daily sales', format: 'parquet' }]);
  assert.equal((await call('list_datasets', { offset: page.nextOffset })).datasets[0].name, 'later');
  const meta = await call('describe_dataset', { dataset: 'sales' });
  assert.equal(meta.rowCount, '3');
  assert.equal(meta.fileCount, 1);
  assert.equal(meta.sizeBytes, String(sales().length));
  assert.deepEqual(meta.columns.map(c => c.name), ['id', 'store']);
  assert.ok(!JSON.stringify(meta).includes('private-file'));
  const args = { dataset: 'sales', columns: ['store', 'id'], limit: 2 };
  const first = await call('read_dataset', args);
  assert.equal(first.version, meta.version);
  assert.deepEqual(first.rows, [{ store: '東京', id: String(id) }, { store: null, id: String(id + 1n) }]);
  assert.equal(first.nextOffset, 2);
  await fails('read_dataset', { ...args, offset: 2 }, /version/);
  const next = { ...args, version: first.version, offset: first.nextOffset, output: 'arrow' };
  const last = await call('read_dataset', next);
  assert.equal(last.nextOffset, null);
  assert.deepEqual(decode(last).toArray(), [{ store: 'Oslo', id: id + 2n }]);
  await writeFile(join(dir, 'replacement'), sales());
  await rename(join(dir, 'replacement'), file);
  await fails('read_dataset', next, /version changed/);
  await fails('describe_dataset', { dataset: 'other' }, /Unknown dataset/);
  await fails('read_dataset', { dataset: 'sales', files: [file] }, /[Ii]nvalid|[Uu]nrecognized/);
  await fails('query_dataset', { dataset: 'sales', sql: 'DELETE FROM lakehouse_table' }, /.+/);
  await fails('query_dataset', { dataset: 'sales', secondTable: { table: 'x', namespace: ['n'] }, sql: joinSql }, /catalog/);
});

test('Parquet joins Arrow, pins both inputs and preserves exact signed IDs and unique aliases', async t => {
  const bytes = Buffer.from(sales());
  const left = bufferDataset('sales', 'parquet', bytes);
  bytes.fill(0);
  const right = bufferDataset('amounts', 'arrow', amounts());
  const { call, fails } = await embedded(t, [left, right]);
  const args = { dataset: 'sales', secondDataset: { dataset: 'amounts' }, sql: joinSql };
  const joined = await call('query_dataset', args);
  assert.deepEqual(joined.rows.map(r => r.id), ids.map(String));
  assert.deepEqual(joined.rows.map(r => r.cents), [37, 99, 10]);
  const { version } = joined.secondDataset;
  const pinned = { ...args, version: joined.version, secondDataset: { dataset: 'amounts', version } };
  const arrow = await call('query_dataset', { ...pinned, output: 'arrow', limit: 1 });
  assert.equal(arrow.truncated, true);
  assert.deepEqual(decode(arrow).toArray(), [{ id, cents: 37 }]);
  const repeated = await call('query_dataset', {
    dataset: 'sales', sql: 'SELECT id AS n, id AS n FROM lakehouse_table', output: 'arrow',
  });
  assert.deepEqual(decode(repeated).toArray()[0], { n: id, 'n#2': id });
  await fails('query_dataset', { ...args, secondDataset: { dataset: 'amounts', version: 'past' } }, /version changed/);
  await fails('query_dataset', { ...args, secondTable: { namespace: ['n'], table: 'x' } }, /either/);
  await fails('query_dataset', { ...args, limit: 1, maxRows: 2 }, /either/);
});

test('the demo joins historical Iceberg rows and returns typed streams from table tools', async t => {
  const { call, fails } = await start(t, ['--demo'], { LAKEHOUSE_MCP_MAX_RESULT_ROWS: '2' });
  const orders = { namespace: ['analytics'], table: 'orders' };
  const current = await call('describe_table', orders);
  const history = await call('read_metadata_table', { ...orders, metadataTable: 'snapshots' });
  const snapshotId = history.rows.find(r => r.snapshot_id !== current.currentSnapshot['snapshot-id']).snapshot_id;
  const args = {
    dataset: 'refunds', secondTable: { ...orders, snapshotId },
    sql: 'SELECT a.order_id, a.refund_cents, b.cents FROM lakehouse_table a JOIN lakehouse_second b ON a.order_id = b.id ORDER BY a.order_id',
  };
  const refunds = await call('query_dataset', args);
  assert.equal(refunds.secondTable.snapshotId, snapshotId);
  assert.deepEqual(refunds.rows, [{ order_id: '1', refund_cents: 500, cents: 2500 }]);
  assert.equal((await call('query_dataset', { ...args, secondTable: orders })).count, 2);
  await fails('query_dataset', { ...args, secondTable: { ...orders, snapshotId, ref: 'main' } }, /either/);
  const shipments = await call('read_dataset', { dataset: 'shipments' });
  assert.equal(shipments.nextOffset, 2);
  const sample = await call('read_table', { ...orders, snapshotId, columns: ['id'], output: 'arrow' });
  assert.deepEqual(decode(sample).toArray(), [{ id: 1n }, { id: 2n }]);
  const query = await call('query_table', { ...orders, sql: 'SELECT COUNT(*) AS n FROM lakehouse_table', output: 'arrow' });
  assert.deepEqual(decode(query).toArray(), [{ n: 3n }]);
});

test('a numeric cap returns the requested rows and detects one more row for truncation', async t => {
  const dataset = bufferDataset('sales', 'parquet', sales());
  const { call, fails } = await embedded(t, [dataset], {}, { maxResultRows: 2, maxSqlLength: 1_000 });
  const sql = 'SELECT id FROM lakehouse_table ORDER BY id';
  const page = await call('query_dataset', { dataset: 'sales', sql, maxRows: 10 });
  assert.equal(page.count, 2);
  assert.equal(page.maxRows, 2);
  assert.equal(page.truncated, true);
  const exact = await call('query_dataset', { dataset: 'sales', sql: sql + ' LIMIT 2' });
  assert.equal(exact.count, 2);
  assert.equal(exact.truncated, false);
  await fails('query_dataset', { dataset: 'sales', sql: sql + ' /*' + 'a'.repeat(1_000) + '*/' }, /1000/);
});

test('scan, working set and wire budgets apply to datasets and allow exact metadata counts', async t => {
  const a = bufferDataset('sales', 'parquet', sales());
  const b = bufferDataset('amounts', 'arrow', amounts());
  const { call, fails } = await embedded(t, [a, b], { LAKEHOUSE_MCP_MAX_SCANNED_ROWS: '2' });
  const count = await call('query_dataset', { dataset: 'sales', sql: 'SELECT COUNT(*) AS n FROM lakehouse_table' });
  assert.deepEqual(count.rows, [{ n: '3' }]);
  await fails('query_dataset', { dataset: 'sales', sql: 'SELECT SUM(id) FROM lakehouse_table' }, /limit/i);
  const pair = await embedded(t, [a, b], { LAKEHOUSE_MCP_MAX_SCANNED_ROWS: '5' });
  await pair.fails('query_dataset', { dataset: 'sales', sql: joinSql, secondDataset: { dataset: 'amounts' } }, /limit/i);
  const wide = bufferDataset('wide', 'arrow', tableToIPC(tableFromArrays({ label: ['x'.repeat(900)] })));
  const small = await embedded(t, [wide], { LAKEHOUSE_MCP_MAX_RESPONSE_BYTES: '1024' });
  for (const output of ['arrow', 'json']) {
    await small.fails('read_dataset', { dataset: 'wide', output }, /response budget/);
  }
});

test('a self join opens one view and every failure releases all open files', async t => {
  const underlying = bufferDataset('amounts', 'arrow', amounts());
  let opens = 0;
  let closed = 0;
  const tracked = {
    ...underlying,
    async open(ctx) {
      opens++;
      return { ...await underlying.open(ctx), close() { closed++; } };
    },
  };
  const { call, fails } = await embedded(t, [tracked, { ...tracked, name: 'copy' }]);
  const args = { dataset: 'amounts', secondDataset: { dataset: 'amounts' }, sql: joinSql };
  assert.equal((await call('query_dataset', args)).count, 3);
  assert.equal(opens, 1);
  await fails('query_dataset', { ...args, secondDataset: { dataset: 'amounts', version: 'stale' } }, /version/);
  await fails('query_dataset', { ...args, sql: 'SELECT nope FROM lakehouse_table', secondDataset: { dataset: 'copy' } }, /nope/i);
  assert.equal(opens, 4);
  assert.equal(closed, opens);
});

test('configuration rejects ambiguous names, incomplete arguments and malformed receipts', () => {
  const dataset = bufferDataset('a', 'parquet', sales());
  assert.throws(() => loadDatasetConfig([]), /at least one/);
  assert.throws(() => createServer(loadDatasetConfig([dataset, dataset])), /unique/);
  assert.throws(() => createServer(loadDatasetConfig([{ ...dataset, name: '/path' }])), /valid/);
  assert.throws(() => seaweedDataset('a', 'parquet', 'https://example.com', []), /receipts/);
  assert.throws(() => execFileSync(process.execPath, [cli, '--datasets'], { stdio: 'pipe' }),
    error => error.status === 2 && /--datasets FILE/.test(error.stderr.toString()));
});

test('Arrow output rejects nested results before scanning data pages', async t => {
  const input = bufferDataset('sales', 'parquet', sales());
  let reads = 0;
  const observed = {
    ...input,
    async open(context) {
      const view = await input.open(context);
      return {
        ...view,
        files: view.files.map(file => ({
          ...file,
          async read(...args) {
            reads++;
            return file.read(...args);
          },
        })),
      };
    },
  };
  const { call, fails } = await embedded(t, [observed]);
  await call('describe_dataset', { dataset: 'sales' });
  const metadataReads = reads;
  reads = 0;
  await fails('query_dataset', {
    dataset: 'sales', sql: 'SELECT ARRAY(id, id) AS ids FROM lakehouse_table', output: 'arrow',
  }, /Unsupported SQL type for Arrow output/);
  assert.equal(reads, metadataReads);
  reads = 0;
  const rows = await call('query_dataset', {
    dataset: 'sales', sql: 'SELECT ARRAY(id, id) AS ids FROM lakehouse_table',
  });
  assert.ok(reads > metadataReads);
  assert.deepEqual(rows.rows[0].ids, [String(id), String(id)]);
});
