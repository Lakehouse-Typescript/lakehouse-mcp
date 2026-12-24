import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { join } from 'node:path';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';

const directory = process.argv[2];
assert.ok(directory, 'Pass the clean consumer directory');

const installed = join(directory, 'node_modules/lakehouse-mcp');
const cli = join(installed, 'dist/index.js');
const { version } = JSON.parse(readFileSync(join(installed, 'package.json'), 'utf8'));
function runCli(flag) {
  return execFileSync(process.execPath, [cli, flag], {
    encoding: 'utf8',
    env: { PATH: process.env.PATH ?? '' },
    timeout: 5000,
  }).trim();
}
assert.equal(runCli('--version'), version);
assert.match(runCli('--help'), /ICEBERG_CATALOG_URL/u);

const catalog = createServer((request, response) => {
  response.setHeader('content-type', 'application/json');
  if (request.url.startsWith('/v1/config')) {
    response.end(JSON.stringify({ defaults: {}, overrides: {} }));
  } else if (request.url.startsWith('/v1/namespaces')) {
    response.end(JSON.stringify({ namespaces: [['analytics']] }));
  } else {
    response.writeHead(404).end('{}');
  }
});
catalog.listen(0, '127.0.0.1');
await once(catalog, 'listening');

const client = new Client({ name: 'core-install-check', version: '1.0.0' });
try {
  await client.connect(new StdioClientTransport({
    command: process.execPath,
    args: [cli],
    env: {
      PATH: process.env.PATH ?? '',
      ICEBERG_CATALOG_URL: `http://127.0.0.1:${catalog.address().port}`,
    },
    stderr: 'pipe',
  }));
  const { tools } = await client.listTools();
  assert.ok(tools.some(({ name }) => name === 'list_namespaces'));
  const result = await client.callTool({ name: 'list_namespaces', arguments: {} });
  assert.notEqual(result.isError, true, JSON.stringify(result));
  assert.deepEqual(result.structuredContent.namespaces, [['analytics']]);
  console.log('Core install completed an MCP handshake and REST query');
} finally {
  await client.close();
  await new Promise((resolve) => catalog.close(resolve));
}
