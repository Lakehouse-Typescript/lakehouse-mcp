import assert from 'node:assert/strict';
import test from 'node:test';
import { loadConfig } from '../dist/config.js';

function restEnvironment(overrides = {}) {
  return {
    ICEBERG_CATALOG_URL: 'https://catalog.example.com',
    ...overrides,
  };
}

test('REST catalog defaults use bounded results and S3 storage', () => {
  const config = loadConfig(restEnvironment());

  assert.equal(config.catalogType, 'rest');
  assert.equal(config.catalogUrl, 'https://catalog.example.com/');
  assert.equal(config.timeoutMs, 30_000);
  assert.equal(config.maxResultRows, 500);
  assert.equal(config.maxScannedRows, 100_000);
  assert.equal(config.maxJoinComparisons, 1_000_000);
  assert.equal(config.maxWorkingMemoryBytes, 32 * 1024 * 1024);
  assert.equal(config.maxResponseBytes, 1_000_000);
  assert.equal(config.maxSqlLength, 16_384);
  assert.deepEqual(config.s3, {});
  assert.deepEqual(config.secrets, []);
});

test('REST catalogs require a URL and secure transport by default', () => {
  assert.throws(
    () => loadConfig({}),
    /ICEBERG_CATALOG_URL is required for REST catalogs/,
  );
  assert.throws(
    () => loadConfig(restEnvironment({ ICEBERG_CATALOG_URL: 'http://catalog.example.com' })),
    /Remote catalogs use HTTPS/,
  );
});

test('trusted local HTTP catalogs can use a bearer token', () => {
  const config = loadConfig(restEnvironment({
    ICEBERG_CATALOG_URL: 'http://localhost:8181',
    ICEBERG_TOKEN: 'local-token',
  }));

  assert.equal(config.catalogUrl, 'http://localhost:8181/');
  assert.equal(config.token, 'local-token');
  assert.ok(config.secrets.includes('local-token'));
});

test('remote HTTP catalogs require explicit opt-in and cannot use catalog credentials', () => {
  const config = loadConfig(restEnvironment({
    ICEBERG_CATALOG_URL: 'http://catalog.example.com',
    ICEBERG_ALLOW_INSECURE_HTTP: 'true',
  }));
  assert.equal(config.catalogUrl, 'http://catalog.example.com/');

  assert.throws(
    () => loadConfig(restEnvironment({
      ICEBERG_CATALOG_URL: 'http://catalog.example.com',
      ICEBERG_ALLOW_INSECURE_HTTP: 'true',
      ICEBERG_TOKEN: 'remote-token',
    })),
    /Remote catalog authentication requires an HTTPS catalog URL/,
  );
});

test('OAuth client credentials require the complete set and cannot combine with a bearer token', () => {
  assert.throws(
    () => loadConfig(restEnvironment({ ICEBERG_CLIENT_ID: 'reader' })),
    /OAuth2 uses ICEBERG_OAUTH_TOKEN_URL, ICEBERG_CLIENT_ID, and ICEBERG_CLIENT_SECRET together/,
  );

  assert.throws(
    () => loadConfig(restEnvironment({
      ICEBERG_TOKEN: 'bearer-token',
      ICEBERG_OAUTH_TOKEN_URL: 'https://identity.example.com/token',
      ICEBERG_CLIENT_ID: 'reader',
      ICEBERG_CLIENT_SECRET: 'client-secret',
    })),
    /Choose ICEBERG_TOKEN or the OAuth2 settings/,
  );

  const config = loadConfig(restEnvironment({
    ICEBERG_OAUTH_TOKEN_URL: 'https://identity.example.com/token',
    ICEBERG_CLIENT_ID: 'reader',
    ICEBERG_CLIENT_SECRET: 'client-secret',
    ICEBERG_OAUTH_SCOPE: 'catalog.read',
  }));
  assert.deepEqual(config.oauth2, {
    tokenUrl: 'https://identity.example.com/token',
    clientId: 'reader',
    clientSecret: 'client-secret',
    scope: 'catalog.read',
  });
  assert.ok(config.secrets.includes('client-secret'));
});

test('catalog headers reject case-insensitive duplicates and control characters', () => {
  assert.throws(
    () => loadConfig(restEnvironment({
      ICEBERG_CATALOG_HEADERS: JSON.stringify({ Authorization: 'one', authorization: 'two' }),
    })),
    /must not contain duplicate header names/,
  );

  assert.throws(
    () => loadConfig(restEnvironment({
      ICEBERG_CATALOG_HEADERS: JSON.stringify({ 'X-Test': 'bad\nvalue' }),
    })),
    /header values must not contain control characters/,
  );
});

test('AWS Glue requires a region and warehouse and defaults to vended credentials', () => {
  assert.throws(
    () => loadConfig({ ICEBERG_CATALOG_TYPE: 'aws-glue' }),
    /ICEBERG_AWS_REGION, AWS_REGION, or AWS_DEFAULT_REGION is required for AWS Glue/,
  );

  const config = loadConfig({
    ICEBERG_CATALOG_TYPE: 'aws-glue',
    ICEBERG_AWS_REGION: 'eu-central-1',
    ICEBERG_WAREHOUSE: '123456789012',
  });
  assert.equal(config.catalogType, 'aws-glue');
  assert.equal(config.accessDelegation, 'vended-credentials');
  assert.deepEqual(config.s3, {});

  assert.throws(
    () => loadConfig({
      ICEBERG_CATALOG_TYPE: 'aws-glue',
      ICEBERG_AWS_REGION: 'eu-central-1',
      ICEBERG_WAREHOUSE: '123456789012',
      ICEBERG_TOKEN: 'not-used-by-glue',
    }),
    /AWS Glue uses the AWS credential chain for catalog authentication/,
  );
});

test('storage providers are selected for BigLake and OneLake catalog hosts', () => {
  const bigLake = loadConfig(restEnvironment({
    ICEBERG_CATALOG_URL: 'https://biglake.googleapis.com',
  }));
  assert.equal(typeof bigLake.token, 'function');
  assert.equal(typeof bigLake.gcs?.token, 'function');
  assert.equal(bigLake.s3, undefined);

  const oneLake = loadConfig(restEnvironment({
    ICEBERG_CATALOG_URL: 'https://tenant.fabric.microsoft.com',
  }));
  assert.equal(typeof oneLake.azure?.credentials, 'function');
  assert.equal(oneLake.gcs, undefined);
});

test('numeric limits reject unsafe values and enforce their documented ranges', () => {
  assert.throws(
    () => loadConfig(restEnvironment({ LAKEHOUSE_MCP_MAX_RESULT_ROWS: '0' })),
    /LAKEHOUSE_MCP_MAX_RESULT_ROWS must be an integer from 1 to 5000/,
  );
  assert.throws(
    () => loadConfig(restEnvironment({ LAKEHOUSE_MCP_TIMEOUT_MS: '1.5' })),
    /LAKEHOUSE_MCP_TIMEOUT_MS must be an integer from 100 to 300000/,
  );
});

test('S3 application credentials are lazy and require explicit opt-in', () => {
  for (const mode of ['auto', 'remote-signing', 'vended-credentials', 'none']) {
    const config = loadConfig(restEnvironment({ ICEBERG_ACCESS_DELEGATION: mode }));
    assert.equal(typeof config.s3.credentials, mode === 'none' ? 'function' : 'undefined');
  }
});
