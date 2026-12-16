import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import { defineSchema, optional, required, stringifyIcebergJson } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';

const packageVersion = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')).version;

let directory;
let http;
let client;
let catalogUrl;
let firstSnapshot;

function page(items, params) {
  const start = Number(params.get('pageToken') ?? 0);
  const size = Number(params.get('pageSize') ?? items.length);
  const end = Math.min(start + size, items.length);
  return { items: items.slice(start, end), next: end < items.length ? String(end) : undefined };
}

async function connectClient(overrides = {}) {
  const instance = new Client({ name: 'lakehouse-mcp-test', version: '1.0.0' });
  await instance.connect(new StdioClientTransport({
    command: process.execPath,
    args: [join(process.cwd(), 'dist/index.js')],
    env: {
      PATH: process.env.PATH ?? '',
      ICEBERG_CATALOG_URL: catalogUrl,
      ICEBERG_ALLOW_LOCAL_FILE_IO: 'true',
      ICEBERG_TOKEN: 'fixture-secret',
      ...overrides,
    },
    stderr: 'pipe',
  }));
  return instance;
}

async function call(name, args = {}, connection = client) {
  const result = await connection.callTool({ name, arguments: args });
  return { error: result.isError === true, data: result.structuredContent };
}

const orders = { namespace: ['analytics'], table: 'orders' };
const longColumns = Array.from({ length: 6 }, (_, index) => `column_${index}_${'x'.repeat(170)}`);

before(async () => {
  directory = await mkdtemp(join(tmpdir(), 'lakehouse-mcp-test-'));
  let table = await LocalTable.create(directory, defineSchema([
    required('id', 'long'),
    optional('region', 'string'),
    optional('note', 'string'),
    optional(' order ', 'string'),
    optional('a`b', 'string'),
    optional('amount', 'decimal(12,2)'),
    optional('day', 'date'),
    optional('clock', 'time'),
    optional('occurred_at', 'timestamp'),
    optional('occurred_z', 'timestamptz'),
    optional('payload', 'binary'),
    ...longColumns.map((name) => optional(name, 'string')),
  ]));
  table = await table.append([
    {
      id: 1n, region: 'west', note: 'x'.repeat(700), ' order ': 'first', 'a`b': 'quoted',
      amount: '12.30', day: 0, clock: 3_723_400_000n,
      occurred_at: '2026-01-02T03:04:05.123456', occurred_z: '2026-01-02T03:04:05.123456Z',
      payload: new Uint8Array([0, 255]),
    },
    { id: 2n, region: 'east', note: 'y'.repeat(700) },
  ]);
  firstSnapshot = String(table.currentSnapshot()['snapshot-id']);
  table = await table.updateSchema((edit) => edit.addColumn('new_column', 'string'));
  table = await table.append([{ id: 3n, region: 'west', note: 'new', new_column: 'added' }]);
  const metadata = structuredClone(table.metadata);
  metadata.refs.baseline = { type: 'tag', 'snapshot-id': BigInt(firstSnapshot) };
  metadata.properties = { owner: 'analytics', 'api-token': 'fixture-secret' };
  metadata.snapshots[0].summary['api-token'] = 'fixture-secret';

  http = createServer((request, response) => {
    const url = new URL(request.url, 'http://localhost');
    const { pathname, searchParams } = url;
    let body;
    if (pathname === '/v1/config') {
      body = { defaults: {}, overrides: {} };
    } else if (pathname === '/v1/namespaces') {
      const parent = searchParams.get('parent');
      const names = parent === 'analytics'
        ? [['analytics', 'daily'], ['analytics', 'weekly']]
        : [['analytics'], ['marketing'], ['sales']];
      const { items, next } = page(names, searchParams);
      body = { namespaces: items, 'next-page-token': next };
    } else if (pathname === '/v1/namespaces/analytics/tables') {
      const identifiers = ['orders', 'events', 'summary']
        .map((name) => ({ namespace: ['analytics'], name }));
      const { items, next } = page(identifiers, searchParams);
      body = { identifiers: items, 'next-page-token': next };
    } else if (pathname === '/v1/namespaces/analytics/tables/slow') {
      const timer = setTimeout(() => response.end('{}'), 10_000);
      response.on('close', () => clearTimeout(timer));
      return;
    } else if (pathname === '/v1/namespaces/analytics/tables/orders') {
      body = { 'metadata-location': table.metadataLocation, metadata };
    } else {
      response.statusCode = 404;
      body = { error: { message: 'Table unavailable: fixture-secret', type: 'NoSuchTableException', code: 404 } };
    }
    response.setHeader('content-type', 'application/json');
    response.end(stringifyIcebergJson(body));
  });
  http.listen(0, '127.0.0.1');
  await once(http, 'listening');
  catalogUrl = `http://127.0.0.1:${http.address().port}`;
  client = await connectClient();
});

after(async () => {
  await client?.close();
  if (http) await new Promise((resolve) => http.close(resolve));
  if (directory) await rm(directory, { recursive: true, force: true });
});

test('publishes read-only tools over stdio', async () => {
  assert.deepEqual(client.getServerVersion(), { name: 'lakehouse-mcp', version: packageVersion });
  const { tools } = await client.listTools();
  assert.deepEqual(tools.map(({ name }) => name).sort(), [
    'describe_table', 'list_namespaces', 'list_tables', 'query_table',
    'read_metadata_table', 'read_table',
  ]);
  for (const { annotations } of tools) {
    assert.equal(annotations.readOnlyHint, true);
    assert.equal(annotations.destructiveHint, false);
  }
});

test('pages through namespaces and tables, including nested namespaces', async () => {
  const first = await call('list_namespaces', { limit: 2 });
  assert.equal(first.error, false);
  assert.deepEqual(first.data.namespaces, [['analytics'], ['marketing']]);
  assert.equal(first.data.nextOffset, 2);
  const last = await call('list_namespaces', { limit: 2, offset: first.data.nextOffset });
  assert.deepEqual(last.data.namespaces, [['sales']]);
  assert.equal(last.data.nextOffset, null);
  const children = await call('list_namespaces', { parent: ['analytics'], limit: 1 });
  assert.deepEqual(children.data.namespaces, [['analytics', 'daily']]);
  assert.equal(children.data.nextOffset, 1);
  const tables = await call('list_tables', { namespace: ['analytics'], limit: 1, offset: 1 });
  assert.equal(tables.data.tables[0].name, 'events');
  assert.equal(tables.data.nextOffset, 2);
});

test('describes the table and redacts sensitive metadata properties', async () => {
  const { error, data } = await call('describe_table', orders);
  assert.equal(error, false);
  assert.equal(data.formatVersion, 2);
  assert.equal(data.schema.fields[0].name, 'id');
  assert.equal(data.properties.owner, 'analytics');
  assert.equal(data.properties['api-token'], '[redacted]');
  assert.equal(data.refs.baseline['snapshot-id'], firstSnapshot);
});

test('reads current, projected and historical rows with an explicit truncation flag', async () => {
  const current = await call('read_table', { ...orders, columns: ['id', 'region'], limit: 2 });
  assert.equal(current.error, false);
  assert.equal(current.data.count, 2);
  assert.equal(current.data.truncated, true);
  for (const row of current.data.rows) {
    assert.equal(row.region, { 1: 'west', 2: 'east', 3: 'west' }[row.id]);
  }
  const historical = await call('read_table', { ...orders, columns: ['id'], snapshotId: firstSnapshot });
  assert.equal(historical.error, false);
  assert.deepEqual(historical.data.rows.sort((a, b) => a.id.localeCompare(b.id)), [{ id: '1' }, { id: '2' }]);
  assert.equal(historical.data.truncated, false);
  const tagged = await call('read_table', { ...orders, columns: ['id'], ref: 'baseline' });
  assert.deepEqual(tagged.data.rows.sort((a, b) => a.id.localeCompare(b.id)), historical.data.rows);
  const evolved = await call('query_table', {
    ...orders, sql: 'SELECT new_column FROM lakehouse_table WHERE id = 3',
  });
  assert.deepEqual(evolved.data.rows, [{ new_column: 'added' }]);
  const oldSchema = await call('query_table', {
    ...orders, snapshotId: firstSnapshot, sql: 'SELECT new_column FROM lakehouse_table',
  });
  assert.equal(oldSchema.error, true);
});

test('preserves exact column names when reading rows', async () => {
  const result = await call('read_table', {
    ...orders, columns: [' order ', 'a`b'], snapshotId: firstSnapshot,
  });
  assert.equal(result.error, false, JSON.stringify(result.data));
  assert.ok(result.data.rows.some((row) => row[' order '] === 'first' && row['a`b'] === 'quoted'));
});

test('reads long column names independently of the user SQL length limit', async () => {
  const shortSql = await connectClient({ LAKEHOUSE_MCP_MAX_SQL_LENGTH: '1000' });
  try {
    const result = await call('read_table', { ...orders, columns: longColumns, limit: 1 }, shortSql);
    assert.equal(result.error, false, JSON.stringify(result.data));
    assert.deepEqual(result.data.rows, [Object.fromEntries(longColumns.map((name) => [name, null]))]);
  } finally {
    await shortSql.close();
  }
});

test('formats Iceberg scalar values for MCP clients', async () => {
  const result = await call('query_table', {
    ...orders,
    sql: 'SELECT amount, day, clock, occurred_at, occurred_z, payload FROM lakehouse_table WHERE id = 1',
  });
  assert.equal(result.error, false, JSON.stringify(result.data));
  assert.deepEqual(result.data.rows, [{
    amount: '12.30', day: '1970-01-01', clock: '01:02:03.4',
    occurred_at: '2026-01-02T03:04:05.123456', occurred_z: '2026-01-02T03:04:05.123456Z',
    payload: { encoding: 'base64', data: 'AP8=' },
  }]);
});

test('runs SQL with unique output keys and bounded results', async () => {
  const result = await call('query_table', {
    ...orders,
    sql: 'SELECT id AS x, id AS x FROM lakehouse_table ORDER BY id',
    maxRows: 2,
  });
  assert.equal(result.error, false);
  assert.deepEqual(result.data.columns.map(({ key }) => key), ['x', 'x#2']);
  assert.deepEqual(result.data.rows, [{ x: '1', 'x#2': '1' }, { x: '2', 'x#2': '2' }]);
  assert.equal(result.data.truncated, true);
  const historical = await call('query_table', {
    ...orders, ref: 'baseline', sql: 'SELECT COUNT(*) AS n FROM lakehouse_table',
  });
  assert.deepEqual(historical.data.rows, [{ n: '2' }]);
});

test('reads snapshot and file metadata from real Iceberg files', async () => {
  const snapshots = await call('read_metadata_table', { ...orders, metadataTable: 'snapshots' });
  assert.equal(snapshots.error, false);
  assert.equal(snapshots.data.count, 2);
  assert.equal(snapshots.data.rows[0].summary['api-token'], '[redacted]');
  for (const metadataTable of ['history', 'refs', 'metadata_log_entries', 'files', 'partitions']) {
    const result = await call('read_metadata_table', { ...orders, metadataTable });
    assert.equal(result.error, false, `${metadataTable}: ${JSON.stringify(result.data)}`);
    assert.ok(result.data.count > 0, metadataTable);
  }
  for (const metadataTable of [
    'manifests', 'all_manifests', 'entries', 'all_entries', 'data_files',
    'delete_files', 'all_files', 'all_data_files', 'all_delete_files', 'position_deletes',
  ]) {
    const result = await call('read_metadata_table', { ...orders, metadataTable, limit: 1 });
    assert.equal(result.error, false, `${metadataTable}: ${JSON.stringify(result.data)}`);
  }
  const page = await call('read_metadata_table', { ...orders, metadataTable: 'snapshots', limit: 1 });
  assert.equal(page.data.nextOffset, 1);
  const last = await call('read_metadata_table', {
    ...orders, metadataTable: 'snapshots', limit: 1, offset: page.data.nextOffset,
  });
  assert.equal(last.data.count, 1);
  assert.equal(last.data.nextOffset, null);
});

test('times out catalog requests and remains usable after cancellation', async () => {
  const short = await connectClient({ LAKEHOUSE_MCP_TIMEOUT_MS: '100' });
  try {
    const result = await call('describe_table', { ...orders, table: 'slow' }, short);
    assert.equal(result.error, true);
  } finally {
    await short.close();
  }
  await assert.rejects(client.callTool({
    name: 'describe_table', arguments: { ...orders, table: 'slow' },
  }, { signal: AbortSignal.timeout(50) }));
  const result = await call('describe_table', orders);
  assert.equal(result.error, false);
});

test('reports invalid selections, SQL and catalog errors', async () => {
  const selection = await call('read_table', { ...orders, snapshotId: firstSnapshot, ref: 'baseline' });
  assert.equal(selection.error, true);
  assert.match(selection.data.error, /Choose either snapshotId or ref/);
  const write = await call('query_table', { ...orders, sql: 'DELETE FROM lakehouse_table' });
  assert.equal(write.error, true);
  const missing = await call('describe_table', { ...orders, table: 'missing' });
  assert.equal(missing.error, true);
  assert.doesNotMatch(missing.data.error, /fixture-secret/);
});

test('enforces response and scan budgets through the MCP protocol', async () => {
  const limited = await connectClient({
    LAKEHOUSE_MCP_MAX_RESPONSE_BYTES: '1024',
    LAKEHOUSE_MCP_MAX_SCANNED_ROWS: '1',
  });
  try {
    const scan = await call('query_table', { ...orders, sql: 'SELECT SUM(id) FROM lakehouse_table' }, limited);
    assert.equal(scan.error, true);
    assert.match(scan.data.error, /limit|rows/i);
  } finally {
    await limited.close();
  }
  const small = await connectClient({ LAKEHOUSE_MCP_MAX_RESPONSE_BYTES: '1024' });
  try {
    const response = await call('read_table', { ...orders, columns: ['note'], limit: 2 }, small);
    assert.equal(response.error, true);
    assert.match(response.data.error, /response budget/i);
  } finally {
    await small.close();
  }
});
