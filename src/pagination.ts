import type { CallToolResult } from '@modelcontextprotocol/server';
import { fitResult, jsonValue, ResponseSizeError } from './format.js';

export const maxOffset = 1_000_000;
const pageSizeHint = 'Increase LAKEHOUSE_MCP_MAX_RESPONSE_BYTES to fit the smallest page.';

export function listingOptions(offset: number, limit: number, signal: AbortSignal) {
  // Batch the skipped entries and one lookahead, even for a one-item page.
  const requested = offset + limit + 1;
  return { limit: requested, pageSize: Math.min(requested, 100), signal };
}

export async function pageResult(
  source: AsyncIterable<unknown>,
  options: {
    field: 'namespaces' | 'tables' | 'rows';
    extra?: Record<string, unknown>;
    offset: number;
    limit: number;
    signal: AbortSignal;
    maxBytes: number;
    mapItem?: (item: unknown) => unknown;
  },
): Promise<CallToolResult> {
  const { offset, limit, signal, maxBytes, mapItem } = options;
  const items: unknown[] = [];
  let index = 0;
  let more = false;
  let bytes = 0;
  for await (const item of source) {
    signal.throwIfAborted();
    if (index++ < offset) continue;
    if (items.length === limit) {
      more = true;
      break;
    }
    const value = jsonValue(mapItem ? mapItem(item) : item);
    // Each entry appears in both structuredContent and the escaped text.
    // Stop streaming once even two compact copies cannot fit.
    bytes += 2 * Buffer.byteLength(JSON.stringify(value));
    if (bytes > maxBytes) {
      if (!items.length) throw new ResponseSizeError(maxBytes, pageSizeHint);
      more = true;
      break;
    }
    items.push(value);
  }

  function fitPage(entries: unknown[], hasMore: boolean) {
    const count = entries.length;
    const nextOffset = hasMore ? offset + count : null;
    const response = fitResult({
      ...options.extra, [options.field]: entries, count, nextOffset,
    }, maxBytes);
    if (response && nextOffset !== null && nextOffset > maxOffset) {
      throw new Error(`The next page exceeds the maximum offset of ${maxOffset}. Narrow the selection.`);
    }
    return response;
  }

  const full = fitPage(items, more);
  if (full) return full;

  // Only oversized pages need a search. Include the cursor and both MCP
  // representations in each measurement, without reading the source again.
  let best: CallToolResult | undefined;
  let low = 1;
  let high = items.length - 1;
  while (low <= high) {
    const count = Math.floor((low + high) / 2);
    const candidate = fitPage(items.slice(0, count), true);
    if (candidate) {
      best = candidate;
      low = count + 1;
    } else {
      high = count - 1;
    }
  }
  if (!best) throw new ResponseSizeError(maxBytes, pageSizeHint);
  return best;
}
