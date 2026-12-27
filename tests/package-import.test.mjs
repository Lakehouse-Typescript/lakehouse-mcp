import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import test from 'node:test';

test('the package exposes a server factory without starting the CLI', () => {
  const output = execFileSync(process.execPath, ['--input-type=module', '-e', `
    import { createServer, loadConfig } from 'lakehouse-mcp';
    if (typeof createServer !== 'function' || typeof loadConfig !== 'function') process.exit(1);
    const server = createServer(loadConfig({ ICEBERG_CATALOG_URL: 'http://localhost:8181' }));
    await server[Symbol.asyncDispose]();
    process.stdout.write('imported');
  `], { cwd: new URL('..', import.meta.url), encoding: 'utf8', timeout: 5000, stdio: ['ignore', 'pipe', 'pipe'] });
  assert.equal(output, 'imported');
});
