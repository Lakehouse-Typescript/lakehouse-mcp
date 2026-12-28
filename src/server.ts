import { createRequire } from 'node:module';
import { McpServer } from '@modelcontextprotocol/server';
import { icebergSource, SqlSession, validateSqlLimits, type PlanStep } from 'iceberg-sql';
import type { TableIdentifier } from 'iceberg-typescript/rest';
import * as z from 'zod/v4';
import type { LakehouseMcpConfig } from './config.js';
import { basicJoin, pinPair, registerPair, type Pair } from './pinned.js';
import { selectSnapshot } from 'iceberg-typescript/metadata';
import { estimateCost } from './query-cost.js';
import { checkChangeRange, scanChangeRange } from './snapshot-changes.js';
import { CatalogConnection } from './catalog.js';
import { errorResult, ResponseBudget, successResult } from './format.js';
import { sqlJsonValue } from './sql-values.js';
import { isWholeTableCount, metadataRowCount } from './metadata-count.js';
import type { RestTable } from 'iceberg-typescript/rest';

const tableName = z.string().min(1).max(255);
const namespaceSchema = z.array(z.string().min(1).max(255)).max(8);
const metadataTableSchema = z.enum([
  'snapshots', 'history', 'refs', 'metadata_log_entries', 'manifests',
  'all_manifests', 'entries', 'all_entries', 'files', 'data_files',
  'delete_files', 'all_files', 'all_data_files', 'all_delete_files',
  'partitions', 'position_deletes',
]);
const snapshotIdSchema = z.string().regex(/^-?(?:0|[1-9]\d{0,18})$/).refine((value) => {
  if (!/^-?(?:0|[1-9]\d{0,18})$/.test(value)) return false;
  const id = BigInt(value);
  return id >= -(2n ** 63n) && id < 2n ** 63n;
}, 'Snapshot ID must be a signed 64-bit decimal integer.');
const selectionFields = {
  snapshotId: snapshotIdSchema.optional().describe('Exact snapshot ID as a decimal string.'),
  ref: z.string().min(1).max(255).optional().describe('Iceberg branch or tag name.'),
};
const secondTableField = z.strictObject({
  namespace: namespaceSchema.min(1), table: tableName, ...selectionFields,
}).optional().describe('Second pinned Iceberg table, available as lakehouse_second.');
const maxOffset = 1_000_000;
const offsetSchema = z.number().int().min(0).max(maxOffset).default(0)
  .describe('Number of entries to skip. Use nextOffset from the previous result.');
const rowLimitSchema = z.number().int().min(1).optional()
  .describe('Maximum number of rows to return, capped by the server.');
const sensitiveMetadataKey = /secret|token|password|credential|private[-_]?key|(?:access|api)[-_]?key|authorization|cookie|sas(?:[-_]?token)?|signature/i;

const supportsJoinLimit = (() => {
  try {
    validateSqlLimits({ maxJoinComparisons: 1 });
    return true;
  } catch {
    return false;
  }
})();

function requiresJoinLimit(plan: PlanStep): boolean {
  const pending = [plan];
  let scans = 0;
  while (pending.length) {
    const step = pending.pop()!;
    if (/join|subquer|unnest/i.test(step.operator)) return true;
    if (step.operator === 'Scan' && ++scans > 1) return true;
    if (step.inputs) pending.push(...step.inputs);
  }
  return false;
}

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
  selection: { snapshotId?: bigint; ref?: string },
  maxSqlLength: number,
  pair?: Pair,
): SqlSession {
  const session = new SqlSession({
    access: 'restricted',
    limits: {
      ...(supportsJoinLimit && { maxJoinComparisons: config.maxJoinComparisons }),
      maxResultRows: config.maxResultRows + 1,
      maxScannedRows: config.maxScannedRows,
      maxWorkingMemoryBytes: config.maxWorkingMemoryBytes,
      maxSqlLength,
      maxSqlTokens: 1_024,
      maxStringLength: Math.min(config.maxResponseBytes, 1_000_000),
      maxRecursionLevel: 20,
      maxRecursionRows: Math.min(config.maxScannedRows, 100_000),
    },
  });
  if (pair) return registerPair(session, pair, config, supportsJoinLimit);
  return session.register('lakehouse_table', icebergSource(table, {
    ...selection,
    ...(selection.snapshotId !== undefined || selection.ref !== undefined
      ? { useSnapshotSchema: true } : {}),
  }));
}

function snapshotSelection(snapshotId?: string, ref?: string) {
  if (snapshotId !== undefined && ref !== undefined) {
    throw new Error('Choose either snapshotId or ref.');
  }
  return {
    ...(snapshotId !== undefined && { snapshotId: BigInt(snapshotId) }),
    ...(ref !== undefined && { ref }),
  };
}

function rowLimit(limit: number | undefined, maxRows: number | undefined, fallback: number, cap: number): number {
  if (limit !== undefined && maxRows !== undefined && limit !== maxRows) {
    throw new Error('Choose either limit or maxRows.');
  }
  return Math.min(limit ?? maxRows ?? fallback, cap);
}

function nextPageOffset(offset: number, count: number): number {
  const next = offset + count;
  if (next > maxOffset) {
    throw new Error(`The next page exceeds the maximum offset of ${maxOffset}. Narrow the selection.`);
  }
  return next;
}

async function catalogPage<T>(
  source: AsyncIterable<T>,
  offset: number,
  limit: number,
  signal: AbortSignal,
) {
  const items: T[] = [];
  let index = 0;
  for await (const item of source) {
    signal.throwIfAborted();
    if (index++ < offset) continue;
    if (items.length === limit) {
      return { items, nextOffset: nextPageOffset(offset, items.length) };
    }
    items.push(item);
  }
  return { items, nextOffset: null };
}

async function executeTableQuery(
  config: LakehouseMcpConfig,
  table: RestTable,
  sql: string,
  maxRows: number,
  signal: AbortSignal,
  selection: { snapshotId?: bigint; ref?: string },
  maxSqlLength = config.maxSqlLength,
  pair?: Pair,
) {
  const session = restrictedSession(config, table, selection, maxSqlLength, pair);
  if (!supportsJoinLimit) {
    const plan = await session.explain(sql, { signal });
    if (requiresJoinLimit(plan) && !(pair && basicJoin(plan, sql))) {
      throw new Error('Join and subquery queries require an iceberg-sql version with join limits.');
    }
  }
  const result = await session.stream(sql, {
    signal,
    maxResultRows: maxRows + 1,
  });
  const count = !pair && isWholeTableCount(sql) ? metadataRowCount(table, selection) : undefined;
  if (count !== undefined) await result.rows.return();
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
  const rows: Record<string, unknown>[] = [];
  const budget = new ResponseBudget(config.maxResponseBytes);
  let truncated = false;
  const rowsToRead = count === undefined ? result.rows : (async function* () { yield [count]; })();
  for await (const row of rowsToRead) {
    signal.throwIfAborted();
    if (rows.length === maxRows) {
      truncated = true;
      break;
    }
    rows.push(budget.add(Object.fromEntries(
      outputColumns.map(({ key, index }) => [key, sqlJsonValue(row[index] ?? null)]),
    )));
  }
  return { columns, rows, count: rows.length, truncated };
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
      inputSchema: z.strictObject({
        parent: namespaceSchema.default([]).describe('Parent namespace parts. Use an empty list for top-level namespaces.'),
        limit: z.number().int().min(1).default(100).describe('Maximum number of namespaces to return, capped at 500.'),
        offset: offsetSchema,
      }),
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: true,
      },
    },
    async ({ parent, limit: requestedLimit, offset }, context) => toolResult(config, async () => {
      const limit = Math.min(requestedLimit, 500);
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const catalog = await connection.get(signal);
      const { items: namespaces, nextOffset } = await catalogPage(catalog.iterateNamespaces(parent, {
        limit: offset + limit + 1,
        pageSize: Math.min(limit, 100),
        signal,
      }), offset, limit, signal);
      return { namespaces, count: namespaces.length, nextOffset };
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
      inputSchema: z.strictObject({
        namespace: namespaceSchema.min(1).describe('Namespace parts, from top level to leaf.'),
        limit: z.number().int().min(1).default(100).describe('Maximum number of tables to return, capped at 500.'),
        offset: offsetSchema,
      }),
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: true,
      },
    },
    async ({ namespace, limit: requestedLimit, offset }, context) => toolResult(config, async () => {
      const limit = Math.min(requestedLimit, 500);
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const catalog = await connection.get(signal);
      const { items: tables, nextOffset } = await catalogPage(catalog.iterateTables(namespace, {
        limit: offset + limit + 1,
        pageSize: Math.min(limit, 100),
        signal,
      }), offset, limit, signal);
      return { namespace, tables, count: tables.length, nextOffset };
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
      inputSchema: z.strictObject({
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
      inputSchema: z.strictObject({
        namespace: namespaceSchema.min(1).describe('Namespace parts, from top level to leaf.'),
        table: tableName.describe('Iceberg table name.'),
        columns: z.array(z.string().min(1).max(255)).min(1).max(100).optional().describe('Top-level column names to return.'),
        limit: rowLimitSchema,
        maxRows: rowLimitSchema,
        ...selectionFields,
      }),
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: true,
      },
    },
    async ({ namespace, table: name, columns, limit: requestedLimit, maxRows, snapshotId, ref }, context) => toolResult(config, async () => {
      const limit = rowLimit(requestedLimit, maxRows, defaultLimit, config.maxResultRows);
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const selection = snapshotSelection(snapshotId, ref);
      const catalog = await connection.get(signal);
      const id = tableIdentifier(namespace, name);
      const loaded = await catalog.loadTable(id, { signal });
      const projection = columns?.map(quoteIdentifier).join(', ') ?? '*';
      const sql = `SELECT ${projection} FROM lakehouse_table LIMIT ${limit + 1}`;
      const result = await executeTableQuery(
        config,
        loaded,
        sql,
        limit,
        signal,
        selection,
        Math.max(config.maxSqlLength, sql.length),
      );
      return {
        identifier: id,
        ...(snapshotId !== undefined && { snapshotId }),
        ...(ref !== undefined && { ref }),
        ...result,
        limit,
      };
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
      description: 'Run read-only SQL against lakehouse_table and an optional pinned lakehouse_second.',
      inputSchema: z.strictObject({
        namespace: namespaceSchema.min(1).describe('Namespace parts, from top level to leaf.'),
        table: tableName.describe('Iceberg table name.'),
        secondTable: secondTableField,
        sql: z.string().trim().min(1).max(config.maxSqlLength).describe('Read-only SQL statement using lakehouse_table as the selected table.'),
        limit: rowLimitSchema,
        maxRows: rowLimitSchema,
        ...selectionFields,
      }),
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: true,
      },
    },
    async ({ namespace, table: name, sql, limit, maxRows: requestedRows, snapshotId, ref, secondTable }, context) => toolResult(config, async () => {
      const maxRows = rowLimit(limit, requestedRows, defaultLimit, config.maxResultRows);
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const selection = snapshotSelection(snapshotId, ref);
      const catalog = await connection.get(signal);
      const id = tableIdentifier(namespace, name);
      const loaded = await catalog.loadTable(id, { signal });
      const pair = secondTable && await pinPair(catalog, loaded, selection, secondTable, signal);
      const result = await executeTableQuery(
        config,
        loaded,
        sql,
        maxRows,
        signal,
        selection,
        config.maxSqlLength,
        pair,
      );
      return {
        identifier: id,
        ...(snapshotId !== undefined && { snapshotId }),
        ...(ref !== undefined && { ref }),
        ...pair?.response,
        ...result,
        maxRows,
      };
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
      description: 'Inspect bounded rows from an Iceberg metadata table. File and manifest tables may require storage access.',
      inputSchema: z.strictObject({
        namespace: namespaceSchema.min(1).describe('Namespace parts, from top level to leaf.'),
        table: tableName.describe('Iceberg table name.'),
        metadataTable: metadataTableSchema.describe('Iceberg metadata table to read.'),
        limit: z.number().int().min(1).default(defaultLimit).describe('Maximum number of metadata rows to return, capped by the server.'),
        offset: offsetSchema,
      }),
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: true,
      },
    },
    async ({ namespace, table: name, metadataTable, limit: requestedLimit, offset }, context) => toolResult(config, async () => {
      const limit = Math.min(requestedLimit, config.maxResultRows);
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const catalog = await connection.get(signal);
      const id = tableIdentifier(namespace, name);
      const rows: unknown[] = [];
      const budget = new ResponseBudget(config.maxResponseBytes);
      let index = 0;
      let nextOffset: number | null = null;
      for await (const row of catalog.scanMetadata(id, metadataTable, { signal })) {
        signal.throwIfAborted();
        if (index++ < offset) continue;
        if (rows.length === limit) {
          nextOffset = nextPageOffset(offset, rows.length);
          break;
        }
        rows.push(budget.add(redactMetadataRow(row)));
      }
      return { identifier: id, metadataTable, rows, count: rows.length, limit, nextOffset };
    })(),
  );
}

export function createServer(config: LakehouseMcpConfig): McpServer & AsyncDisposable {
  const server = new McpServer(
    { name: 'lakehouse-mcp', version: createRequire(import.meta.url)('../package.json').version },
    { maxToolInputElements: 2_000 },
  );
  const connection = new CatalogConnection(config);

  const annotations = { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: true };
  const target = { namespace: namespaceSchema.min(1), table: tableName };
  server.registerTool('explain_query', {
    title: 'Explain a table query',
    description: 'Plan a restricted SQL statement and estimate data rows and bytes from snapshot totals before pruning.',
    inputSchema: z.strictObject({
      ...target, ...selectionFields, secondTable: secondTableField, sql: z.string().trim().min(1).max(config.maxSqlLength),
    }),
    annotations,
  }, async ({ namespace, table, sql, snapshotId, ref, secondTable }, context) => toolResult(config, async () => {
    const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
    const selection = snapshotSelection(snapshotId, ref);
    const identifier = tableIdentifier(namespace, table);
    const catalog = await connection.get(signal);
    const loaded = await catalog.loadTable(identifier, { signal });
    const pair = secondTable && await pinPair(catalog, loaded, selection, secondTable, signal);
    const session = restrictedSession(config, loaded, selection, config.maxSqlLength, pair);
    const plan = await session.explain(sql, { signal });
    return { identifier, ...pair?.response, plan, cost: estimateCost(loaded, selection, pair, plan, sql, config.maxScannedRows) };
  })());

  server.registerTool('inspect_partitions', {
    title: 'Inspect Iceberg partitions',
    description: 'Inspect partition values, data and delete counts, and average file size at a pinned snapshot.',
    inputSchema: z.strictObject({
      ...target, ...selectionFields, specId: z.number().int().nonnegative().optional(),
      minFiles: z.number().int().nonnegative().default(0), offset: offsetSchema, limit: rowLimitSchema,
    }),
    annotations,
  }, async ({ namespace, table, snapshotId, ref, specId, minFiles, offset, limit: requested }, context) =>
    toolResult(config, async () => {
      const limit = rowLimit(requested, undefined, 100, config.maxResultRows);
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const catalog = await connection.get(signal);
      const identifier = tableIdentifier(namespace, table);
      const loaded = await catalog.loadTable(identifier, { signal });
      const snapshot = selectSnapshot(loaded.metadata, snapshotSelection(snapshotId, ref));
      const pinned = snapshot?.['snapshot-id'] ?? null;
      const rows: unknown[] = [];
      const budget = new ResponseBudget(config.maxResponseBytes);
      let examined = 0, matched = 0;
      let nextOffset: number | null = null;
      if (pinned !== null) {
        for await (const row of catalog.scanMetadata(identifier, 'partitions', { snapshotId: pinned, signal })) {
          signal.throwIfAborted();
          if (++examined > config.maxScannedRows) throw new Error('Partition scan exceeds the scanned row limit.');
          if ((specId !== undefined && row.spec_id !== specId) || row.file_count < minFiles) continue;
          if (matched++ < offset) continue;
          if (rows.length === limit) {
            nextOffset = nextPageOffset(offset, rows.length);
            break;
          }
          rows.push(budget.add({
            ...row, averageDataFileBytes: row.file_count ? row.total_data_file_size_in_bytes / BigInt(row.file_count) : null,
          }));
        }
      }
      return { identifier, snapshotId: pinned, rows, count: rows.length, nextOffset };
    })());

  const changeColumns = z.array(tableName).min(1).max(100)
    .refine((names) => new Set(names).size === names.length, 'Choose distinct top-level columns.');
  server.registerTool('read_snapshot_changes', {
    title: 'Read Iceberg snapshot changes',
    description: 'Read logical row changes after from through to. Supply identifierColumns to pair before and after images.',
    inputSchema: z.strictObject({
      ...target, from: snapshotIdSchema, to: snapshotIdSchema,
      columns: changeColumns.optional(), identifierColumns: changeColumns.optional(),
      offset: offsetSchema, limit: rowLimitSchema, maxRows: rowLimitSchema,
    }),
    annotations,
  }, async ({ namespace, table, from, to, columns, identifierColumns, offset, limit: requested, maxRows }, context) =>
    toolResult(config, async () => {
      const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
      const limit = rowLimit(requested, maxRows, 100, config.maxResultRows);
      const identifier = tableIdentifier(namespace, table);
      const catalog = await connection.get(signal);
      const loaded = await catalog.loadTable(identifier, { signal });
      const fromSnapshotExclusive = BigInt(from);
      const toSnapshot = BigInt(to);
      const appends = checkChangeRange(loaded, fromSnapshotExclusive, toSnapshot, config, signal);
      const fields = new Map(loaded.schema.fields.map((field) => [field.name, field]));
      for (const name of columns ?? []) {
        if (!fields.has(name)) throw new Error('Choose top-level columns in the table schema.');
      }
      for (const name of identifierColumns ?? []) {
        if (typeof fields.get(name)?.type !== 'string') throw new Error('Choose primitive top-level identifiers.');
      }
      const rows: unknown[] = [];
      const budget = new ResponseBudget(config.maxResponseBytes);
      let nextOffset: number | null = null;
      let seen = 0;
      const bytes = config.maxWorkingMemoryBytes;
      if (fromSnapshotExclusive !== toSnapshot) {
        for await (const change of scanChangeRange(
          catalog, identifier, fromSnapshotExclusive, toSnapshot, appends,
          columns, identifierColumns, offset + limit + 1, bytes, signal,
        )) {
          signal.throwIfAborted();
          if (++seen > config.maxScannedRows) throw new Error('Change scan exceeds the scanned row limit.');
          if (seen <= offset) continue;
          if (rows.length === limit) {
            nextOffset = nextPageOffset(offset, rows.length);
            break;
          }
          const { type, snapshotId, ordinal, row } = change;
          rows.push(budget.add({ type, snapshotId, ordinal, row }));
        }
      }
      signal.throwIfAborted();
      return { identifier, from, to, rows, count: rows.length, limit, nextOffset, truncated: nextOffset !== null };
    })());

  server.registerTool('compare_snapshots', {
    title: 'Compare Iceberg snapshot totals',
    description: 'Compare schema IDs and recorded file, row and byte totals. Deltas are to minus from.',
    inputSchema: z.strictObject({ ...target, from: snapshotIdSchema, to: snapshotIdSchema }),
    annotations,
  }, async ({ namespace, table, from, to }, context) => toolResult(config, async () => {
    const signal = operationSignal(context.mcpReq.signal, config.timeoutMs);
    const identifier = tableIdentifier(namespace, table);
    const catalog = await connection.get(signal);
    const loaded = await catalog.loadTable(identifier, { signal });
    const find = (id: string) => {
      const snapshot = loaded.metadata.snapshots?.find(entry => String(entry['snapshot-id']) === id);
      if (!snapshot) throw new Error(`Unknown snapshot ${id}`);
      return snapshot;
    };
    const before = find(from);
    const after = find(to);
    const totals = ['total-records', 'total-data-files', 'total-delete-files', 'total-files-size'];
    const total = (value: unknown) =>
      typeof value === 'string' && /^\d{1,20}$/.test(value) ? BigInt(value) : null;
    const changes = Object.fromEntries(totals.map(key => {
      const start = total(before.summary?.[key]);
      const end = total(after.summary?.[key]);
      return [key, { from: start, to: end, delta: start === null || end === null ? null : end - start }];
    }));
    return { identifier, from, to, changes,
      schemaId: { from: before['schema-id'] ?? null, to: after['schema-id'] ?? null } };
  })());

  registerListNamespaces(server, config, connection);
  registerListTables(server, config, connection);
  registerDescribeTable(server, config, connection);
  registerReadTable(server, config, connection);
  registerQueryTable(server, config, connection);
  registerReadMetadataTable(server, config, connection);

  return Object.assign(server, { [Symbol.asyncDispose]: () => server.close() });
}
