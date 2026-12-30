import { rmSync } from 'node:fs';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { defineSchema, required, stringifyIcebergJson } from 'iceberg-typescript';
import { writeParquet } from 'parquet-typescript';
import { encodeArrow } from './datasets/arrow.js';
import { bufferDataset } from './datasets/buffer.js';
import { LocalTable } from 'iceberg-typescript/table';
import { loadConfig, readLimits, type LakehouseMcpConfig } from './config.js';

const origin = 'https://demo.invalid';
const namespace = ['analytics'];
const collection = '/v1/namespaces/analytics/tables';

// Keep the standard REST reader and SQL limits. Only the sample metadata travels
// through this in-process transport. Request paths never become filesystem paths.
function catalogTransport(tables: Map<string, LocalTable>): typeof fetch {
  const json = (value: unknown, status = 200) => new Response(stringifyIcebergJson(value), {
    status, headers: { 'content-type': 'application/json' },
  });
  return async (input, init) => {
    const request = new Request(input, init);
    request.signal.throwIfAborted();
    const { origin: host, pathname, searchParams } = new URL(request.url);
    if (host === origin && request.method === 'GET') {
      if (pathname === '/v1/config') return json({ defaults: {}, overrides: {} });
      if (pathname === '/v1/namespaces') {
        return json({ namespaces: searchParams.get('parent') ? [] : [namespace] });
      }
      if (pathname === collection) {
        return json({ identifiers: Array.from(tables.keys(), name => ({ namespace, name })) });
      }
      if (pathname.startsWith(collection + '/')) {
        const table = tables.get(pathname.slice(collection.length + 1));
        if (table) return json({ 'metadata-location': table.metadataLocation, metadata: table.metadata });
      }
    }
    return json({ error: { message: 'Unknown demo resource', type: 'NoSuchTableException', code: 404 } }, 404);
  };
}

/** CLI-only demo. A fresh directory belongs to this one stdio process. */
export async function demoConfig(): Promise<LakehouseMcpConfig> {
  const root = await mkdtemp(join(tmpdir(), 'lakehouse-mcp-demo-'));
  process.once('exit', () => rmSync(root, { recursive: true, force: true }));
  process.once('SIGTERM', () => process.exit(143));
  process.once('SIGINT', () => process.exit(130));

  let orders = await LocalTable.create(join(root, 'orders'), defineSchema([
    required('id', 'long'), required('store_id', 'int'), required('cents', 'int'),
  ]));
  orders = await orders.append([
    { id: 1n, store_id: 1, cents: 2500 },
    { id: 2n, store_id: 2, cents: 1800 },
  ]);
  orders = await orders.append([{ id: 3n, store_id: 2, cents: 1500 }]);
  const stores = await LocalTable.create(join(root, 'stores'), defineSchema([
    required('id', 'int'), required('city', 'string'),
  ]));
  const cities = await stores.append([{ id: 1, city: 'Berlin' }, { id: 2, city: 'Oslo' }]);

  return {
    ...loadConfig({ ICEBERG_CATALOG_URL: origin, ICEBERG_ALLOW_LOCAL_FILE_IO: 'true' }),
    ...readLimits(process.env),
    datasets: [
      bufferDataset('refunds', 'parquet', writeParquet([
        { name: 'order_id', type: 'long', required: true },
        { name: 'refund_cents', type: 'int', required: true },
      ], [{ order_id: 1n, refund_cents: 500 }, { order_id: 3n, refund_cents: 200 }])),
      bufferDataset('shipments', 'arrow', encodeArrow([
        { key: 'order_id', type: 'bigint' }, { key: 'carrier', type: 'string' },
      ], [[1n, 'bike'], [2n, 'rail'], [3n, 'rail']], 8192)),
    ],
    catalogFetch: catalogTransport(new Map<string, LocalTable>([['orders', orders], ['stores', cities]])),
  };
}
