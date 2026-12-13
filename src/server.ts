import { McpServer } from '@modelcontextprotocol/server';
import { icebergSource, SqlSession } from 'iceberg-sql';
import type { TableIdentifier } from 'iceberg-typescript/rest';
import * as z from 'zod/v4';
import type { LakehouseMcpConfig } from './config.js';
import { CatalogConnection } from './catalog.js';
import { errorResult, successResult } from './format.js';
import type { RestTable } from 'iceberg-typescript/rest';

const tableName = z.string().trim().min(1).max(255);
const namespaceSchema = z.array(z.string().trim().min(1).max(255)).max(8);
const metadataTableSchema = z.enum(['snapshots', 'history', 'refs']);
const sensitiveMetadataKey = /secret|token|password|credential|private[-_]?key|(?:access|api)[-_]?key|authorization|cookie|sas(?:[-_]?token)?|signature/i;

function operationSignal(requestSignal: AbortSignal, timeoutMs: number): AbortSignal {
  return AbortSignal.any([requestSignal, AbortSignal.timeout(timeoutMs)]);
}

function tableIdentifier(namespace: readonly string[], name: string): TableIdentifier {
  return { namespace: [...namespace], name };
}

function toolResult<T>(
  config: LakehouseMcpConfig,
  operation: () => Promise<T>,
) {
  return async () => {
    try {
      return successResult(await operation(), config.maxResponseBytes);
    } catch (error) {
      return errorResult(error, config.secrets, config.maxResponseBytes);
    }
  };
}

function restrictedSession(
  config: LakehouseMcpConfig,
  table: RestTable,
): SqlSession {
  return new SqlSession({
    access: 'restricted',
    limits: {
      maxResultRows: config.maxResultRows,
      maxScannedRows: config.maxScannedRows,
      maxWorkingMemoryBytes: config.maxWorkingMemoryBytes,
      maxSqlLength: config.maxSqlLength,
      maxSqlTokens: 1_024,
      maxStringLength: Math.min(config.maxResponseBytes, 1_000_000),
      maxRecursionLevel: 20,
      maxRecursionRows: Math.min(config.maxScannedRows, 100_000),
    },
  }).register('lakehouse_table', icebergSource(table));
}

async function executeTableQuery(
  config: LakehouseMcpConfig,
  table: RestTable,
  sql: string,
  maxRows: number,
  signal: AbortSignal,
) {
  const result = await restrictedSession(config, table).query(sql, {
    signal,
    maxResultRows: maxRows,
  });
  const usedKeys = new Set<string>();
  const outputColumns = result.columns.map(({ name, type }, index) => {
    let key = name;
    let suffix = 2;
    while (usedKeys.has(key)) {
      key = `${name}#${suffix}`;
      suffix += 1;
    }
    usedKeys.add(key);
    return { name, type, key, index };
  });
  const columns = outputColumns.map(({ name, type, key }) => ({ name, type, key }));
  const rows = result.rows.map((row) => Object.fromEntries(
    outputColumns.map(({ key, index }) => [key, row[index]]),
  ));
  return { columns, rows, count: rows.length };
}

function quoteIdentifier(identifier: string): string {
  return `\`${identifier.replaceAll('`', '``')}\``;
}

function redactMetadataProperties(
  properties: Readonly<Record<string, string>> | null | undefined,
): Readonly<Record<string, string>> | null | undefined {
  if (!properties) {
    return properties;
  }
  return Object.fromEntries(
    Object.entries(properties).map(([key, value]) => [
      key,
      sensitiveMetadataKey.test(key) ? '[redacted]' : value,
    ]),
  );
}

function redactMetadataRow(row: unknown): unknown {
  if (!row || typeof row !== 'object' || !('summary' in row)) {
    return row;
  }
  const summary = (row as { summary?: Readonly<Record<string, string>> | null }).summary;
  return {
    ...row,
    summary: redactMetadataProperties(summary),
  };
}

function registerListNamespaces(
  server: McpServer,
  config: LakehouseMcpConfig,
  connection: CatalogConnection,
): void {
  server.registerTool(
    'list_namespaces',
    {
      title: 'List namespaces',
      description: 'List namespaces in the configured Iceberg catalog.',
      inputSchema: z.object({
        parent: namespaceSchema.default([]).describe('Parent namespace parts. Use an empty list for top-level namespaces.'),
        limit: z.number().int().min(1).max(500).default(100).describe('Maximum number of namespaces to return.'),
      }),
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: true,
      },
    },
    async ({ parent, limit }, context) => toolResult(config, async () => {
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const catalog = await connection.get(signal);
      const namespaces = await catalog.listNamespaces(parent, {
        limit,
        pageSize: Math.min(limit, 100),
        signal,
      });
      return { namespaces, count: namespaces.length };
    })(),
  );
}

function registerListTables(
  server: McpServer,
  config: LakehouseMcpConfig,
  connection: CatalogConnection,
): void {
  server.registerTool(
    'list_tables',
    {
      title: 'List tables',
      description: 'List table identifiers in one Iceberg namespace.',
      inputSchema: z.object({
        namespace: namespaceSchema.min(1).describe('Namespace parts, from top level to leaf.'),
        limit: z.number().int().min(1).max(500).default(100).describe('Maximum number of tables to return.'),
      }),
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: true,
      },
    },
    async ({ namespace, limit }, context) => toolResult(config, async () => {
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const catalog = await connection.get(signal);
      const tables = await catalog.listTables(namespace, {
        limit,
        pageSize: Math.min(limit, 100),
        signal,
      });
      return { namespace, tables, count: tables.length };
    })(),
  );
}

function registerDescribeTable(
  server: McpServer,
  config: LakehouseMcpConfig,
  connection: CatalogConnection,
): void {
  server.registerTool(
    'describe_table',
    {
      title: 'Describe table',
      description: 'Return the schema, format version, partition spec, properties, and current snapshot for an Iceberg table.',
      inputSchema: z.object({
        namespace: namespaceSchema.min(1).describe('Namespace parts, from top level to leaf.'),
        table: tableName.describe('Iceberg table name.'),
      }),
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: true,
      },
    },
    async ({ namespace, table: name }, context) => toolResult(config, async () => {
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const catalog = await connection.get(signal);
      const id = tableIdentifier(namespace, name);
      const loaded = await catalog.loadTable(id, { signal });
      return {
        identifier: id,
        formatVersion: loaded.metadata['format-version'],
        schema: loaded.schema,
        partitionSpec: loaded.spec(),
        properties: redactMetadataProperties(loaded.properties()),
        currentSnapshot: (() => {
          const snapshot = loaded.currentSnapshot();
          return snapshot
            ? { ...snapshot, summary: redactMetadataProperties(snapshot.summary) }
            : null;
        })(),
        refs: loaded.refs(),
      };
    })(),
  );
}

function registerReadTable(
  server: McpServer,
  config: LakehouseMcpConfig,
  connection: CatalogConnection,
): void {
  const defaultLimit = Math.min(50, config.maxResultRows);
  server.registerTool(
    'read_table',
    {
      title: 'Read table rows',
      description: 'Read a bounded set of rows from one Iceberg table. Choose columns to keep the result focused.',
      inputSchema: z.object({
        namespace: namespaceSchema.min(1).describe('Namespace parts, from top level to leaf.'),
        table: tableName.describe('Iceberg table name.'),
        columns: z.array(z.string().trim().min(1).max(255)).min(1).max(100).optional().describe('Top-level column names to return.'),
        limit: z.number().int().min(1).max(config.maxResultRows).default(defaultLimit).describe('Maximum number of rows to return.'),
      }),
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: true,
      },
    },
    async ({ namespace, table: name, columns, limit }, context) => toolResult(config, async () => {
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const catalog = await connection.get(signal);
      const id = tableIdentifier(namespace, name);
      const loaded = await catalog.loadTable(id, { signal });
      const projection = columns?.map(quoteIdentifier).join(', ') ?? '*';
      const result = await executeTableQuery(
        config,
        loaded,
        `SELECT ${projection} FROM lakehouse_table LIMIT ${limit}`,
        limit,
        signal,
      );
      return { identifier: id, ...result, limit };
    })(),
  );
}

function registerQueryTable(
  server: McpServer,
  config: LakehouseMcpConfig,
  connection: CatalogConnection,
): void {
  const defaultLimit = Math.min(100, config.maxResultRows);
  server.registerTool(
    'query_table',
    {
      title: 'Query table with SQL',
      description: 'Run a bounded, read-only SQL query against one selected Iceberg table. Refer to that table as lakehouse_table.',
      inputSchema: z.object({
        namespace: namespaceSchema.min(1).describe('Namespace parts, from top level to leaf.'),
        table: tableName.describe('Iceberg table name.'),
        sql: z.string().trim().min(1).max(config.maxSqlLength).describe('Read-only SQL statement using lakehouse_table as the selected table.'),
        maxRows: z.number().int().min(1).max(config.maxResultRows).default(defaultLimit).describe('Maximum number of result rows.'),
      }),
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: true,
      },
    },
    async ({ namespace, table: name, sql, maxRows }, context) => toolResult(config, async () => {
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const catalog = await connection.get(signal);
      const id = tableIdentifier(namespace, name);
      const loaded = await catalog.loadTable(id, { signal });
      const result = await executeTableQuery(
        config,
        loaded,
        sql,
        maxRows,
        signal,
      );
      return { identifier: id, ...result, maxRows };
    })(),
  );
}

function registerReadMetadataTable(
  server: McpServer,
  config: LakehouseMcpConfig,
  connection: CatalogConnection,
): void {
  const defaultLimit = Math.min(100, config.maxResultRows);
  server.registerTool(
    'read_metadata_table',
    {
      title: 'Read Iceberg metadata',
      description: 'Inspect bounded rows from the snapshots, history, or refs metadata table for an Iceberg table.',
      inputSchema: z.object({
        namespace: namespaceSchema.min(1).describe('Namespace parts, from top level to leaf.'),
        table: tableName.describe('Iceberg table name.'),
        metadataTable: metadataTableSchema.describe('Snapshots, history, or table references.'),
        limit: z.number().int().min(1).max(config.maxResultRows).default(defaultLimit).describe('Maximum number of metadata rows to return.'),
      }),
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: true,
      },
    },
    async ({ namespace, table: name, metadataTable, limit }, context) => toolResult(config, async () => {
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const catalog = await connection.get(signal);
      const id = tableIdentifier(namespace, name);
      const rows: unknown[] = [];
      for await (const row of catalog.scanMetadata(id, metadataTable, { signal })) {
        signal.throwIfAborted();
        rows.push(redactMetadataRow(row));
        if (rows.length >= limit) {
          break;
        }
      }
      return { identifier: id, metadataTable, rows, count: rows.length, limit };
    })(),
  );
}

export function createServer(config: LakehouseMcpConfig): McpServer {
  const server = new McpServer(
    { name: 'lakehouse-mcp', version: '0.1.0' },
    { maxToolInputElements: 2_000 },
  );
  const connection = new CatalogConnection(config);

  registerListNamespaces(server, config, connection);
  registerListTables(server, config, connection);
  registerDescribeTable(server, config, connection);
  registerReadTable(server, config, connection);
  registerQueryTable(server, config, connection);
  registerReadMetadataTable(server, config, connection);

  return server;
}
