import assert from 'node:assert/strict';
import test from 'node:test';
import { Client, InMemoryTransport } from '@modelcontextprotocol/client';
import { tableFromArrays, tableToIPC } from 'arrow-typescript';
import {
  bufferDataset, createServer, DEFAULT_MCP_LIMITS, loadConfig, loadDatasetConfig, resolveMcpLimits,
} from 'lakehouse-mcp';
import { DEFAULT_MCP_LIMITS as defaults, readLimits, resolveMcpLimits as resolve } from 'lakehouse-mcp/config';

const budgets = [
  ['timeoutMs', 'LAKEHOUSE_MCP_TIMEOUT_MS', 100, 300_000],
  ['maxResultRows', 'LAKEHOUSE_MCP_MAX_RESULT_ROWS', 1, 5_000],
  ['maxScannedRows', 'LAKEHOUSE_MCP_MAX_SCANNED_ROWS', 1, 5_000_000],
  ['maxJoinComparisons', 'LAKEHOUSE_MCP_MAX_JOIN_COMPARISONS', 1, 10_000_000],
  ['maxWorkingMemoryBytes', 'LAKEHOUSE_MCP_MAX_WORKING_MEMORY_BYTES', 1_048_576, 268_435_456],
  ['maxResponseBytes', 'LAKEHOUSE_MCP_MAX_RESPONSE_BYTES', 1_024, 10_000_000],
  ['maxSqlLength', 'LAKEHOUSE_MCP_MAX_SQL_LENGTH', 1_000, 32_768],
];

test('the public and config entry points share immutable MCP limits', () => {
  assert.equal(defaults, DEFAULT_MCP_LIMITS);
  assert.equal(resolve, resolveMcpLimits);
  assert.ok(Object.isFrozen(defaults));
  assert.deepEqual(resolve(), defaults);
  assert.deepEqual(readLimits({}), defaults);
  assert.deepEqual(Object.keys(defaults).sort(), budgets.map(([key]) => key).sort());

  const overrides = { maxResultRows: 2 };
  const limits = resolveMcpLimits(overrides);
  overrides.maxResultRows = 3;
  assert.ok(Object.isFrozen(limits));
  assert.deepEqual(limits, { ...defaults, maxResultRows: 2 });
  assert.equal(defaults.maxResultRows, 500);
});

test('each budget accepts its endpoints and identifies the source of invalid values', () => {
  for (const [key, variable, min, max] of budgets) {
    for (const value of [min, max]) {
      const expected = { ...defaults, [key]: value };
      assert.deepEqual(resolve({ [key]: value }), expected);
      assert.deepEqual(readLimits({ [variable]: `  ${value}  ` }), expected);
    }
    for (const value of [min - 1, max + 1, min + 0.5, NaN, Infinity]) {
      assert.throws(() => resolve({ [key]: value }), { name: 'RangeError', message: new RegExp(key) });
      assert.throws(() => readLimits({ [variable]: String(value) }), { name: 'Error', message: new RegExp(variable) });
    }
    assert.throws(() => resolve({ [key]: String(min) }), new RegExp(key));
    assert.throws(() => resolve({ [key]: null }), new RegExp(key));
    assert.deepEqual(readLimits({ [variable]: '  ' }), defaults);
  }
  assert.throws(() => resolve({ maxRows: 1 }), /Unknown MCP limit: maxRows/);
  for (const input of [null, 1, [], 'limits']) {
    assert.throws(() => resolve(input), TypeError);
  }
});

test('catalog and dataset loaders prefer explicit numbers, then the environment, then defaults', () => {
  const env = {
    ICEBERG_CATALOG_URL: 'https://catalog.example.com',
    LAKEHOUSE_MCP_MAX_RESULT_ROWS: '4',
    LAKEHOUSE_MCP_TIMEOUT_MS: '5000',
  };
  const overrides = { maxResultRows: 2 };
  const limits = resolveMcpLimits(overrides, env);
  assert.deepEqual(limits, { ...defaults, timeoutMs: 5_000, maxResultRows: 2 });
  const catalog = loadConfig(env, overrides);
  const local = loadDatasetConfig([{ name: 'orders' }], env, overrides);
  for (const [key, value] of Object.entries(limits)) {
    assert.equal(catalog[key], value);
    assert.equal(local[key], value);
  }
  assert.equal(local.catalogType, 'datasets');
  assert.equal(local.allowLocalFileIO, false);
});

test('server limits stay fixed for tool discovery and execution and omit connection details', async t => {
  const values = Array.from({ length: 76 }, (_, id) => id);
  const dataset = bufferDataset('sales', 'arrow', tableToIPC(tableFromArrays({ id: values })));
  const env = { ICEBERG_CATALOG_URL: 'https://catalog.example.com', ICEBERG_TOKEN: 'private' };
  const limits = resolveMcpLimits({ maxResultRows: 75 });
  for (const config of [loadDatasetConfig([dataset], {}, limits), { ...loadConfig(env, limits), datasets: [dataset] }]) {
    const server = createServer(config);
    const client = new Client({ name: 'limit-check', version: '1' });
    t.after(async () => {
      await client.close();
      await server[Symbol.asyncDispose]();
    });
    config.maxResultRows = 1;
    assert.deepEqual(server.limits, limits);
    assert.ok(Object.isFrozen(server.limits));
    assert.throws(() => { server.limits = defaults; }, TypeError);
    const [a, b] = InMemoryTransport.createLinkedPair();
    await server.connect(a);
    await client.connect(b);
    const { tools } = await client.listTools();
    const sources = config.catalogType === 'datasets' ? ['dataset'] : ['dataset', 'table'];
    for (const source of sources) {
      for (const [action, primary, alias, size] of [['read', 'limit', 'maxRows', 50], ['query', 'maxRows', 'limit', 75]]) {
        const tool = tools.find(t => t.name === `${action}_${source}`);
        const fields = tool.inputSchema.properties;
        assert.match(fields[primary].description, new RegExp(`Defaults to ${size}, capped at 75`));
        assert.match(fields[alias].description, new RegExp(`Alias for ${primary}`));
      }
    }
    const read = await client.callTool({ name: 'read_dataset', arguments: { dataset: 'sales' } });
    assert.equal(read.structuredContent.count, 50);
    const query = await client.callTool({
      name: 'query_dataset', arguments: { dataset: 'sales', sql: 'SELECT id FROM lakehouse_table' },
    });
    assert.equal(query.structuredContent.count, 75);
    assert.equal(query.structuredContent.truncated, true);
  }
});

test('embedded servers capture class and own budget getters once', async t => {
  let reads = 0;
  class Settings {
    get maxResultRows() { reads++; return 11; }
  }
  assert.equal(resolveMcpLimits(new Settings()).maxResultRows, 11);
  const initial = loadConfig({ ICEBERG_CATALOG_URL: 'https://catalog.example.com' });
  delete initial.maxResultRows;
  const config = Object.assign(new Settings(), initial);
  let deadlines = 0;
  Object.defineProperty(config, 'timeoutMs', {
    enumerable: true, get() { deadlines++; return 4567; },
  });
  const server = createServer(config);
  t.after(() => server.close());
  assert.equal(server.limits.maxResultRows, 11);
  assert.equal(server.limits.timeoutMs, 4567);
  assert.equal(reads, 2);
  assert.equal(deadlines, 1);
});
