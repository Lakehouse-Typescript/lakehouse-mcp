import type { McpServer } from '@modelcontextprotocol/server';
import { icebergSource, type TableProvider } from 'iceberg-sql';
import * as z from 'zod/v4';
import type { CatalogConnection } from '../catalog.js';
import type { LakehouseMcpConfig } from '../config.js';
import { isWholeTableCount } from '../metadata-count.js';
import { pin, registerSources } from '../pinned.js';
import { executeQuery, newSession, supportsJoinLimit } from '../query.js';
import {
  nextPageOffset, offsetSchema, operationSignal, previewRows, quoteIdentifier, rowLimit,
  rowLimitSchema, secondTableField, snapshotSelection, sqlStatementSchema, toolResult,
} from '../tool-support.js';
import { checkVersion, datasetRegistry, type DatasetView } from './registry.js';
import { datasetName, type Dataset, type DatasetContext } from './types.js';

const annotations = { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: true };
const selection = {
  dataset: z.string().regex(datasetName).describe('Configured name from list_datasets.'),
  version: z.string().min(1).max(256).optional().describe('Require this exact dataset version.'),
};
const identity = ({ dataset, version, format }: DatasetView) => ({ dataset, version, format });

export function registerDatasetTools(
  server: McpServer, config: LakehouseMcpConfig, datasets: readonly Dataset[], connection: CatalogConnection,
) {
  const { listing, withDataset } = datasetRegistry(datasets);
  const readRows = previewRows('read', config.maxResultRows);
  const queryRows = previewRows('query', config.maxResultRows);
  const context = (signal: AbortSignal): DatasetContext => ({
    signal: operationSignal(signal, config.timeoutMs),
    maxWorkingMemoryBytes: config.maxWorkingMemoryBytes,
    maxScannedRows: config.maxScannedRows,
  });

  server.registerTool('list_datasets', {
    title: 'List named datasets',
    description: 'List configured Parquet and Arrow datasets in manifest order.',
    inputSchema: z.strictObject({ offset: offsetSchema, limit: rowLimitSchema }),
    annotations,
  }, async ({ offset, limit }) => toolResult(config, async () => {
    const page = listing.slice(offset, offset + rowLimit(limit, undefined, 100, config.maxResultRows));
    const more = offset + page.length < listing.length;
    return { datasets: page, count: page.length, nextOffset: more ? nextPageOffset(offset, page.length) : null };
  })());

  server.registerTool('describe_dataset', {
    title: 'Describe a named dataset',
    description: 'Read SQL columns, version, file count, byte size and row count for a named dataset.',
    inputSchema: z.strictObject(selection),
    annotations,
  }, async (args, request) => toolResult(config, () =>
    withDataset(args, context(request.mcpReq.signal), async ({ provider, ...metadata }) =>
      ({ ...metadata, columns: provider.columns })))());

  server.registerTool('read_dataset', {
    title: 'Read rows from a named dataset',
    description: 'Page through Parquet or Arrow rows. For the next page, send both nextOffset as offset and version.',
    inputSchema: z.strictObject({
      ...selection, ...readRows.fields, offset: offsetSchema,
      columns: z.array(z.string().min(1).max(255)).min(1).max(100).optional(),
    }),
    annotations,
  }, async (args, request) => toolResult(config, async () => {
    if (args.offset && !args.version) {
      throw new Error('Supply the dataset version when continuing a read.');
    }
    const limit = readRows.resolve(args.limit, args.maxRows);
    const ctx = context(request.mcpReq.signal);
    return withDataset(args, ctx, async view => {
      const columns = args.columns?.map(quoteIdentifier).join(', ') ?? '*';
      const sql = `SELECT ${columns} FROM lakehouse_table LIMIT ${limit + 1} OFFSET ${args.offset}`;
      const session = newSession(config, Math.max(sql.length, config.maxSqlLength));
      session.register('lakehouse_table', view.provider);
      const result = await executeQuery(session, config, sql, {
        maxRows: limit, signal: ctx.signal, output: args.output,
      });
      const nextOffset = result.truncated ? nextPageOffset(args.offset, result.count) : null;
      return { ...identity(view), ...result, limit, nextOffset };
    });
  })());

  server.registerTool('query_dataset', {
    title: 'Query a named dataset with SQL',
    description: 'Run read-only SQL on lakehouse_table. Join a second named dataset or pinned Iceberg table as lakehouse_second.',
    inputSchema: z.strictObject({
      ...selection, ...queryRows.fields, sql: sqlStatementSchema(config.maxSqlLength),
      secondDataset: z.strictObject(selection).optional(), secondTable: secondTableField,
    }),
    annotations,
  }, async (args, request) => toolResult(config, async () => {
    const { sql, secondDataset, secondTable, output } = args;
    if (secondDataset && secondTable) {
      throw new Error('Choose either secondDataset or secondTable.');
    }
    if (secondTable && config.catalogType === 'datasets') {
      throw new Error('Configure an Iceberg catalog for secondTable.');
    }
    const maxRows = queryRows.resolve(args.limit, args.maxRows);
    const ctx = context(request.mcpReq.signal);
    const { signal } = ctx;
    return withDataset(args, ctx, async first => {
      const run = async (second?: TableProvider) => {
        const session = newSession(config);
        if (second) {
          registerSources(session, first.provider, second, config, supportsJoinLimit);
        } else {
          session.register('lakehouse_table', first.provider);
        }
        const result = await executeQuery(session, config, sql, {
          maxRows, signal, output, paired: Boolean(second),
          metadataCount: !second && isWholeTableCount(sql) ? first.rowCount : undefined,
        });
        return { ...identity(first), ...result, maxRows };
      };
      if (secondDataset) {
        const join = async (second: DatasetView) =>
          ({ ...await run(second.provider), secondDataset: identity(second) });
        if (first.dataset === secondDataset.dataset) {
          checkVersion(secondDataset, first.version);
          return join(first);
        }
        return withDataset(secondDataset, ctx, join);
      }
      if (secondTable) {
        const selection = snapshotSelection(secondTable.snapshotId, secondTable.ref);
        const identifier = { namespace: secondTable.namespace, name: secondTable.table };
        const catalog = await connection.get(signal);
        const { table, snapshotId } = pin(await catalog.loadTable(identifier, { signal }), selection);
        const source = icebergSource(table, { snapshotId, useSnapshotSchema: true });
        return { ...await run(source), secondTable: { identifier, snapshotId } };
      }
      return run();
    });
  })());
}
