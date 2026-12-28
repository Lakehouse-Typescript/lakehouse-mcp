import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';

test('offline demo isolates the catalog, serves real snapshots and removes its tables', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'mcp-client-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const client = new Client({ name: 'offline-demo', version: '1' });
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [fileURLToPath(new URL('../dist/index.js', import.meta.url)), '--demo'],
    env: {
      TMPDIR: dir, TEMP: dir, TMP: dir,
      ICEBERG_CATALOG_TYPE: 'invalid', ICEBERG_CATALOG_URL: 'invalid',
    },
    stderr: 'pipe',
  });
  const orders = { namespace: ['analytics'], table: 'orders' };
  async function call(name, args = {}) {
    const result = await client.callTool({ name, arguments: args });
    assert.ok(!result.isError, JSON.stringify(result.content));
    return result.structuredContent;
  }
  try {
    await client.connect(transport);
    assert.deepEqual((await call('list_namespaces')).namespaces, [['analytics']]);
    const first = await call('list_tables', { namespace: orders.namespace, limit: 1 });
    assert.equal(first.tables[0].name, 'orders');
    const next = await call('list_tables', { namespace: orders.namespace, offset: first.nextOffset });
    assert.equal(next.tables[0].name, 'stores');
    const history = await call('read_metadata_table', { ...orders, metadataTable: 'snapshots' });
    assert.equal(history.count, 2);
    const current = await call('describe_table', orders);
    const old = history.rows.find(row => row.snapshot_id !== current.currentSnapshot['snapshot-id']);
    const past = await call('read_table', { ...orders, snapshotId: old.snapshot_id });
    assert.equal(past.count, 2);
    const latest = await call('query_table', {
      ...orders, sql: 'SELECT store_id, SUM(cents) AS sales FROM lakehouse_table GROUP BY store_id ORDER BY sales DESC',
    });
    assert.deepEqual(latest.rows.map(row => [Number(row.store_id), Number(row.sales)]), [[2, 3300], [1, 2500]]);
    const joined = await call('query_table', {
      ...orders, secondTable: { namespace: orders.namespace, table: 'stores' },
      sql: 'SELECT a.id, b.city FROM lakehouse_table a JOIN lakehouse_second b ON a.store_id = b.id ORDER BY a.id',
    });
    assert.deepEqual(joined.rows.map(row => row.city), ['Berlin', 'Oslo', 'Oslo']);
    for (const args of [{ ...orders, sql: 'DELETE FROM lakehouse_table' }, { ...orders, table: 'unknown', sql: 'SELECT 1' }]) {
      assert.equal((await client.callTool({ name: 'query_table', arguments: args })).isError, true);
    }
    assert.ok((await readdir(dir)).some(entry => entry.startsWith('lakehouse-mcp-demo-')));
  } finally {
    await client.close();
  }
  assert.deepEqual((await readdir(dir)).filter(entry => entry.startsWith('lakehouse-mcp-demo-')), []);
});
