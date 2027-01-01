import * as z from 'zod/v4';
import type { LakehouseMcpConfig } from './config.js';
import { errorResult, successResult } from './format.js';

export const tableName = z.string().min(1).max(255);
export const namespaceSchema = z.array(z.string().min(1).max(255)).max(8);
export const snapshotIdSchema = z.string().regex(/^-?(?:0|[1-9]\d{0,18})$/).refine((value) => {
  if (!/^-?(?:0|[1-9]\d{0,18})$/.test(value)) {
    return false;
  }
  const id = BigInt(value);
  return id >= -(2n ** 63n) && id < 2n ** 63n;
}, 'Snapshot ID must be a signed 64-bit decimal integer.');
export const selectionFields = {
  snapshotId: snapshotIdSchema.optional().describe('Exact snapshot ID as a decimal string.'),
  ref: z.string().min(1).max(255).optional().describe('Iceberg branch or tag name.'),
};
export const secondTableField = z.strictObject({
  namespace: namespaceSchema.min(1), table: tableName, ...selectionFields,
}).optional().describe('Second pinned Iceberg table, available as lakehouse_second.');
const maxOffset = 1_000_000;
export const offsetSchema = z.number().int().min(0).max(maxOffset).default(0)
  .describe('Number of entries to skip. Use nextOffset from the previous result.');
export const rowLimitSchema = z.number().int().min(1).optional()
  .describe('Maximum number of rows to return, capped by the server.');
const outputSchema = z.enum(['json', 'arrow']).optional()
  .describe('Return JSON rows (default) or a base64 Apache Arrow IPC stream.');

/** Keep the advertised preview size and the runtime cap in sync. */
export function previewRows(operation: 'read' | 'query', cap: number) {
  const fallback = Math.min(operation === 'read' ? 50 : 100, cap);
  const primary = operation === 'read' ? 'limit' : 'maxRows';
  const size = `Maximum rows to return. Defaults to ${fallback}, capped at ${cap}.`;
  const field = (name: typeof primary) =>
    rowLimitSchema.describe(name === primary ? size : `Alias for ${primary}. ${size}`);
  return {
    fields: { limit: field('limit'), maxRows: field('maxRows'), output: outputSchema },
    resolve(limit: number | undefined, maxRows: number | undefined) {
      return rowLimit(limit, maxRows, fallback, cap);
    },
  };
}

export function sqlStatementSchema(maxSqlLength: number) {
  return z.string().trim().min(1).max(maxSqlLength);
}

export function operationSignal(requestSignal: AbortSignal, timeoutMs: number): AbortSignal {
  return AbortSignal.any([requestSignal, AbortSignal.timeout(timeoutMs)]);
}

export function toolResult<T>(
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

export function snapshotSelection(snapshotId?: string, ref?: string) {
  if (snapshotId !== undefined && ref !== undefined) {
    throw new Error('Choose either snapshotId or ref.');
  }
  return {
    ...(snapshotId !== undefined && { snapshotId: BigInt(snapshotId) }),
    ...(ref !== undefined && { ref }),
  };
}

export function rowLimit(limit: number | undefined, maxRows: number | undefined, fallback: number, cap: number): number {
  if (limit !== undefined && maxRows !== undefined && limit !== maxRows) {
    throw new Error('Choose either limit or maxRows.');
  }
  return Math.min(limit ?? maxRows ?? fallback, cap);
}

export function nextPageOffset(offset: number, count: number): number {
  const next = offset + count;
  if (next > maxOffset) {
    throw new Error(`The next page exceeds the maximum offset of ${maxOffset}. Narrow the selection.`);
  }
  return next;
}

export function quoteIdentifier(identifier: string): string {
  return `\`${identifier.replaceAll('`', '``')}\``;
}
