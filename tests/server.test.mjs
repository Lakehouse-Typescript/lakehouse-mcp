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
import { validateSqlLimits } from 'iceberg-sql';

const packageVersion = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')).version;

let directory;
let http;
let client;
let catalogUrl;
let firstSnapshot;
let currentSnapshot;
let movingLoads = 0;
let previousEvent;
let currentEvent;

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
  const original = { 'metadata-location': table.metadataLocation, metadata: table.metadata };
  const empty = await LocalTable.create(join(directory, 'empty'), defineSchema([required('id', 'long')]));
  table = await table.updateSchema((edit) => edit.addColumn('new_column', 'string'));
  table = await table.append([{ id: 3n, region: 'west', note: 'new', new_column: 'added' }]);
  currentSnapshot = String(table.currentSnapshot()['snapshot-id']);
  const metadata = structuredClone(table.metadata);
  metadata.refs.baseline = { type: 'tag', 'snapshot-id': BigInt(firstSnapshot) };
  metadata.properties = { owner: 'analytics', 'api-token': 'fixture-secret' };
  metadata.snapshots[0].summary['api-token'] = 'fixture-secret';

  let events = await LocalTable.create(join(directory, 'events'), defineSchema([
    required('id', 'long'), optional('status', 'string'), optional('note', 'string'),
  ]));
  events = await events.append([{ id: 1n, status: 'ordered', note: 'x'.repeat(750) }, { id: 3n, status: 'open' }]);
  previousEvent = String(events.currentSnapshot()['snapshot-id']);
  events = await events.mergeInto([{ id: 1n, status: 'shipped' }], { keys: ['id'] });
  currentEvent = String(events.currentSnapshot()['snapshot-id']);
  const eventMetadata = structuredClone(events.metadata);
  eventMetadata.properties = { 'api-token': 'fixture-secret' };
  eventMetadata.snapshots[0].summary['api-token'] = 'fixture-secret';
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
    } else if (pathname === '/v1/namespaces/analytics/tables/events') {
      body = { 'metadata-location': events.metadataLocation, metadata: eventMetadata };
    } else if (pathname === '/v1/namespaces/analytics/tables/summary') {
      body = { 'metadata-location': empty.metadataLocation, metadata: empty.metadata };
    } else if (pathname === '/v1/namespaces/analytics/tables/moving') {
      body = movingLoads++ === 0 ? original : { 'metadata-location': table.metadataLocation, metadata };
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
    'compare_snapshots', 'describe_table', 'explain_query', 'inspect_partitions', 'list_namespaces', 'list_tables', 'query_table',
    'read_metadata_table', 'read_snapshot_changes', 'read_table',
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
  assert.equal(current.data.snapshotId, currentSnapshot);
  assert.equal(current.data.count, 2);
  assert.equal(current.data.truncated, true);
  for (const row of current.data.rows) {
    assert.equal(row.region, { 1: 'west', 2: 'east', 3: 'west' }[row.id]);
  }
  const historical = await call('read_table', { ...orders, columns: ['id'], snapshotId: firstSnapshot });
  assert.equal(historical.error, false);
  assert.equal(historical.data.snapshotId, firstSnapshot);
  assert.deepEqual(historical.data.rows.sort((a, b) => a.id.localeCompare(b.id)), [{ id: '1' }, { id: '2' }]);
  assert.equal(historical.data.truncated, false);
  const tagged = await call('read_table', { ...orders, columns: ['id'], ref: 'baseline' });
  assert.equal(tagged.data.snapshotId, firstSnapshot);
  assert.equal(tagged.data.ref, 'baseline');
  assert.deepEqual(tagged.data.rows.sort((a, b) => a.id.localeCompare(b.id)), historical.data.rows);
  const evolved = await call('query_table', {
    ...orders, sql: 'SELECT new_column FROM lakehouse_table WHERE id = 3',
  });
  assert.equal(evolved.data.snapshotId, currentSnapshot);
  assert.deepEqual(evolved.data.rows, [{ new_column: 'added' }]);
  const oldSchema = await call('query_table', {
    ...orders, snapshotId: firstSnapshot, sql: 'SELECT new_column FROM lakehouse_table',
  });
  assert.equal(oldSchema.error, true);
});

test('reports a null snapshot for an empty table across preview, query and plan', async () => {
  const target = { namespace: ['analytics'], table: 'summary' };
  for (const name of ['read_table', 'query_table', 'explain_query']) {
    const { error, data } = await call(name, name === 'read_table' ? target
      : { ...target, sql: 'SELECT id FROM lakehouse_table' });
    assert.equal(error, false, JSON.stringify(data));
    assert.equal(data.snapshotId, null);
    assert.deepEqual(data.identifier, { namespace: ['analytics'], name: 'summary' });
    if (name !== 'explain_query') assert.deepEqual(data.rows, []);
  }
});

test('uses one metadata revision per self-join and refreshes on the next call', async () => {
  const target = { namespace: ['analytics'], table: 'moving' };
  const sql = 'SELECT a.id FROM lakehouse_table a JOIN lakehouse_second b ON a.id = b.id ORDER BY a.id';
  const query = await call('query_table', { ...target, secondTable: target, sql });
  assert.equal(query.error, false, JSON.stringify(query.data));
  assert.equal(query.data.snapshotId, firstSnapshot);
  assert.equal(query.data.secondTable.snapshotId, firstSnapshot);
  assert.deepEqual(query.data.rows, [{ id: '1' }, { id: '2' }]);
  // Count table binding separately from the catalog's per-scan refreshes.
  const beforeExplain = movingLoads;
  const plan = await call('explain_query', { ...target, secondTable: { ...target, ref: 'baseline' }, sql });
  assert.equal(plan.error, false, JSON.stringify(plan.data));
  assert.equal(movingLoads - beforeExplain, 1);
  assert.equal(plan.data.snapshotId, currentSnapshot);
  assert.equal(plan.data.secondTable.snapshotId, firstSnapshot);
  const latest = await call('read_table', { ...target, columns: ['id'] });
  assert.equal(latest.data.snapshotId, currentSnapshot);
  assert.equal(latest.data.count, 3);
  const saved = await call('read_table', { ...target, columns: ['id'], snapshotId: query.data.snapshotId });
  assert.equal(saved.data.count, 2);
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
  assert.equal(historical.data.snapshotId, firstSnapshot);
  assert.deepEqual(historical.data.rows, [{ n: '2' }]);
});

test('counts whole snapshots from metadata without consuming the scan budget', async () => {
  const limited = await connectClient({ LAKEHOUSE_MCP_MAX_SCANNED_ROWS: '1' });
  try {
    const current = await call('query_table', {
      ...orders, sql: 'SELECT COUNT(*) AS n FROM lakehouse_table',
    }, limited);
    assert.equal(current.error, false);
    assert.deepEqual(current.data.rows, [{ n: '3' }]);
    const historical = await call('query_table', {
      ...orders, ref: 'baseline', sql: 'SELECT COUNT(*) AS n FROM lakehouse_table',
    }, limited);
    assert.deepEqual(historical.data.rows, [{ n: '2' }]);
    const filtered = await call('query_table', {
      ...orders, sql: "SELECT COUNT(*) AS n FROM lakehouse_table WHERE region = 'west'",
    }, limited);
    assert.equal(filtered.error, true);
  } finally {
    await limited.close();
  }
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

test('rejects unknown tool arguments and caps requested row counts', async () => {
  const invalid = await client.callTool({
    name: 'query_table',
    arguments: { ...orders, sql: 'SELECT id FROM lakehouse_table', maxRow: 2 },
  });
  assert.equal(invalid.isError, true);
  assert.match(invalid.content[0].text, /maxRow/);

  const limited = await connectClient({ LAKEHOUSE_MCP_MAX_RESULT_ROWS: '2' });
  try {
    const read = await call('read_table', { ...orders, columns: ['id'], limit: 100 }, limited);
    assert.equal(read.error, false);
    assert.equal(read.data.limit, 2);
    assert.equal(read.data.count, 2);
    assert.equal(read.data.truncated, true);

    const query = await call('query_table', {
      ...orders, sql: 'SELECT id FROM lakehouse_table ORDER BY id LIMIT 100', maxRows: 100,
    }, limited);
    assert.equal(query.error, false);
    assert.equal(query.data.maxRows, 2);
    assert.equal(query.data.count, 2);
    assert.equal(query.data.truncated, true);

    const readAlias = await call('read_table', { ...orders, columns: ['id'], maxRows: 1 }, limited);
    assert.equal(readAlias.data.limit, 1);
    const queryAlias = await call('query_table', {
      ...orders, sql: 'SELECT id FROM lakehouse_table', limit: 1,
    }, limited);
    assert.equal(queryAlias.data.maxRows, 1);
    const conflict = await call('read_table', { ...orders, limit: 1, maxRows: 2 }, limited);
    assert.equal(conflict.error, true);
    assert.match(conflict.data.error, /limit or maxRows/);
  } finally {
    await limited.close();
  }
});

test('enforces response and scan budgets through the MCP protocol', async () => {
  const joinLimited = await connectClient({ LAKEHOUSE_MCP_MAX_JOIN_COMPARISONS: '4' });
  try {
    const join = await call('query_table', {
      ...orders, sql: 'SELECT a.id FROM lakehouse_table a CROSS JOIN lakehouse_table b',
    }, joinLimited);
    assert.equal(join.error, true);
    assert.match(join.data.error, /join|comparison/i);
    const expanded = await call('query_table', {
      ...orders,
      sql: "SELECT a.id FROM lakehouse_table a CROSS JOIN UNNEST(SPLIT('x,y,z', ',')) AS u(value)",
    }, joinLimited);
    assert.equal(expanded.error, true);
    assert.match(expanded.data.error, /join|comparison|unnest/i);
  } finally {
    await joinLimited.close();
  }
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

test('meters candidate pairs and expanded rows through the MCP protocol', async () => {
  let supportsJoinLimit = true;
  try {
    validateSqlLimits({ maxJoinComparisons: 1 });
  } catch {
    supportsJoinLimit = false;
  }
  if (process.env.LAKEHOUSE_MCP_REQUIRE_JOIN_LIMIT === '1') {
    assert.equal(supportsJoinLimit, true, 'SQL must support join comparison limits');
  }

  const cross = 'SELECT a.id AS left_id, b.id AS right_id FROM lakehouse_table a CROSS JOIN lakehouse_table b';
  const expanded = "SELECT a.id FROM lakehouse_table a CROSS JOIN UNNEST(SPLIT('x,y,z', ',')) AS u(value)";
  if (!supportsJoinLimit) {
    const single = await call('query_table', { ...orders, sql: 'SELECT id FROM lakehouse_table' });
    assert.equal(single.error, false);
    assert.equal(single.data.count, 3);
    for (const sql of [cross, expanded]) {
      const result = await call('query_table', { ...orders, sql });
      assert.equal(result.error, true);
      assert.match(result.data.error, /require an iceberg-sql version with join limits/i);
    }
    return;
  }

  for (const sql of [cross, expanded]) {
    const allowed = await call('query_table', { ...orders, sql });
    assert.equal(allowed.error, false, JSON.stringify(allowed.data));
    assert.equal(allowed.data.count, 9);
  }
  const limited = await connectClient({ LAKEHOUSE_MCP_MAX_JOIN_COMPARISONS: '4' });
  try {
    const noMatches = 'SELECT a.id FROM lakehouse_table a JOIN lakehouse_table b ON a.id > b.id + 100';
    for (const sql of [cross, noMatches, expanded]) {
      const result = await call('query_table', { ...orders, sql }, limited);
      assert.equal(result.error, true, JSON.stringify(result.data));
      assert.match(result.data.error, /comparison limit of 4/i);
    }
  } finally {
    await limited.close();
  }
});

test('explains a historical query and compares recorded snapshot totals', async () => {
  const explained = await call('explain_query', {
    ...orders, snapshotId: firstSnapshot, sql: 'SELECT id FROM lakehouse_table WHERE id = 1',
  });
  assert.equal(explained.error, false, JSON.stringify(explained.data));
  assert.ok(explained.data.plan.operator);
  const current = await call('describe_table', orders);
  const to = current.data.currentSnapshot['snapshot-id'];
  const result = await call('compare_snapshots', { ...orders, from: firstSnapshot, to });
  assert.equal(result.error, false, JSON.stringify(result.data));
  const totals = result.data.changes['total-records'];
  assert.deepEqual(totals, { from: '2', to: '3', delta: '1' });
  assert.equal((await call('compare_snapshots', { ...orders, from: '-1', to })).error, true);
});

const secondTable = { namespace: ['analytics'], table: 'events' };
const joinSql = 'SELECT a.id, b.status FROM lakehouse_table a JOIN lakehouse_second b ON a.id = b.id ORDER BY a.id';
const eventRange = () => ({ ...secondTable, from: previousEvent, to: currentEvent });

test('reads bounded row changes when snapshot counts stay flat', async () => {
  const totals = await call('compare_snapshots', eventRange());
  assert.equal(totals.data.changes['total-records'].delta, '0');
  const request = { ...eventRange(), columns: ['status'], identifierColumns: ['id'], limit: 1 };
  const first = await call('read_snapshot_changes', request);
  assert.equal(first.error, false, JSON.stringify(first.data));
  assert.deepEqual(first.data.rows, [{ type: 'UPDATE_BEFORE', snapshotId: currentEvent, ordinal: 0, row: { status: 'ordered' } }]);
  assert.equal(first.data.nextOffset, 1);
  assert.equal(first.data.truncated, true);
  const last = await call('read_snapshot_changes', { ...request, offset: first.data.nextOffset });
  assert.deepEqual(last.data.rows, [{ type: 'UPDATE_AFTER', snapshotId: currentEvent, ordinal: 0, row: { status: 'shipped' } }]);
  assert.equal(last.data.nextOffset, null);
  assert.equal(last.data.truncated, false);
  const raw = await call('read_snapshot_changes', eventRange());
  assert.deepEqual(raw.data.rows.map(({ type }) => type), ['DELETE', 'INSERT']);
  assert.equal(raw.data.rows[0].row.id, '1');
  assert.doesNotMatch(JSON.stringify(raw.data), /fixture-secret|metadata-location/);
  const same = await call('read_snapshot_changes', { ...request, from: currentEvent });
  assert.deepEqual(same.data.rows, []);
  for (const invalid of [
    { from: '-99' }, { from: currentEvent, to: previousEvent }, { columns: ['missing'] },
    { identifierColumns: ['missing'] }, { limit: 1, maxRows: 2 },
  ]) assert.equal((await call('read_snapshot_changes', { ...request, ...invalid })).error, true);
});

test('pins query and explain to explicit snapshots and fixed table names', async () => {
  const request = { ...orders, ref: 'baseline', secondTable: { ...secondTable, snapshotId: previousEvent }, sql: joinSql };
  const query = await call('query_table', request);
  assert.equal(query.error, false, JSON.stringify(query.data));
  assert.equal(query.data.snapshotId, firstSnapshot);
  assert.equal(query.data.secondTable.snapshotId, previousEvent);
  assert.deepEqual(query.data.rows, [{ id: '1', status: 'ordered' }]);
  const explained = await call('explain_query', request);
  assert.equal(explained.error, false, JSON.stringify(explained.data));
  assert.deepEqual(explained.data.secondTable, query.data.secondTable);
  assert.equal(explained.data.snapshotId, query.data.snapshotId);
  assert.match(JSON.stringify(explained.data.plan), /lakehouse_second/);
  assert.doesNotMatch(JSON.stringify([query.data, explained.data]), /fixture-secret|metadata-location/);
  const latest = await call('query_table', { ...orders, secondTable, sql: joinSql });
  assert.equal(latest.error, false, JSON.stringify(latest.data));
  assert.equal(latest.data.secondTable.snapshotId, currentEvent);
  assert.deepEqual(latest.data.rows, [{ id: '1', status: 'shipped' }, { id: '3', status: 'open' }]);
  assert.equal((await call('query_table', { ...orders, sql: joinSql })).error, true);
  for (const sql of [
    'DELETE FROM lakehouse_second', 'SELECT * FROM analytics.events', 'SELECT * FROM lakehouse_second.snapshots',
    'SELECT _file FROM lakehouse_second', 'SELECT * FROM lakehouse_second VERSION AS OF ' + previousEvent,
  ]) assert.equal((await call('query_table', { ...request, sql })).error, true, sql);
  for (const badTable of [{ ref: 'missing' }, { snapshotId: '-99' }, { ref: 'main', snapshotId: previousEvent }]) {
    const invalid = { ...request, secondTable: { ...secondTable, ...badTable } };
    assert.equal((await call('query_table', invalid)).error, true);
    assert.equal((await call('explain_query', invalid)).error, true);
  }
});

test('shares scan, comparison, response and timeout budgets across the new reads', async () => {
  const request = { ...orders, secondTable, sql: joinSql };
  const limited = await connectClient({ LAKEHOUSE_MCP_MAX_SCANNED_ROWS: '3' });
  try {
    for (const [name, args] of [['query_table', request], ['read_snapshot_changes', { ...eventRange(), limit: 1 }]]) {
      const result = await call(name, args, limited);
      assert.equal(result.error, true);
      assert.match(result.data.error, /scan|row limit/i);
    }
  } finally {
    await limited.close();
  }
  const small = await connectClient({ LAKEHOUSE_MCP_MAX_RESPONSE_BYTES: '1024', LAKEHOUSE_MCP_MAX_JOIN_COMPARISONS: '1' });
  try {
    const join = await call('query_table', request, small);
    assert.equal(join.error, true);
    assert.match(join.data.error, /comparison/i);
    const changes = await call('read_snapshot_changes', eventRange(), small);
    assert.equal(changes.error, true);
    assert.match(changes.data.error, /response budget/i);
  } finally {
    await small.close();
  }
  const short = await connectClient({ LAKEHOUSE_MCP_TIMEOUT_MS: '150' });
  try {
    const failure = await call('query_table', { ...request, secondTable: { ...secondTable, table: 'slow' } }, short);
    assert.equal(failure.error, true);
    assert.match(failure.data.error, /timeout|timed out|aborted/i);
  } finally {
    await short.close();
  }
});

test('reads a one-record append when both snapshots exceed the row budget', async () => {
  const limited = await connectClient({ LAKEHOUSE_MCP_MAX_SCANNED_ROWS: '1' });
  try {
    const to = (await call('describe_table', orders)).data.currentSnapshot['snapshot-id'];
    const result = await call('read_snapshot_changes', {
      ...orders, from: firstSnapshot, to, columns: ['id'], identifierColumns: ['id'],
    }, limited);
    assert.equal(result.error, false, JSON.stringify(result.data));
    assert.deepEqual(result.data.rows, [{ type: 'INSERT', row: { id: '3' }, ordinal: 0, snapshotId: to }]);
    assert.equal(result.data.nextOffset, null);
  } finally {
    await limited.close();
  }
});

test('inspects pinned partitions and estimates query costs from metadata', async () => {
  const parts = await call('inspect_partitions', { ...orders, ref: 'baseline' });
  assert.equal(parts.error, false, JSON.stringify(parts.data));
  assert.equal(parts.data.snapshotId, firstSnapshot);
  assert.equal(parts.data.rows[0].record_count, '2');
  assert.ok(BigInt(parts.data.rows[0].averageDataFileBytes) > 0n);
  const filtered = await call('inspect_partitions', { ...orders, snapshotId: firstSnapshot, minFiles: 2 });
  assert.deepEqual(filtered.data.rows, []);
  const plan = await call('explain_query', { ...orders, ref: 'baseline', sql: 'SELECT id FROM lakehouse_table' });
  assert.equal(plan.data.cost.estimatedRows, '2', JSON.stringify(plan.data));
  assert.equal(plan.data.snapshotId, firstSnapshot);
  assert.equal(plan.data.cost.inputs[0].snapshotId, firstSnapshot);
  const count = await call('explain_query', { ...orders, sql: 'SELECT count(*) FROM lakehouse_table' });
  assert.equal(count.data.cost.basis, 'metadata_only');
  assert.equal(count.data.cost.estimatedBytes, '0');
  const join = await call('explain_query', { ...orders, secondTable, sql: joinSql });
  assert.equal(join.data.cost.estimatedRows, '5', JSON.stringify(join.data));
});
