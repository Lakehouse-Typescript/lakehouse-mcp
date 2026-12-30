import { icebergSource, SqlError, type PlanStep, type SqlSession, type TableProvider } from 'iceberg-sql';
import { selectSnapshot } from 'iceberg-typescript/metadata';
import type { RestCatalog, RestTable, TableIdentifier } from 'iceberg-typescript/rest';
import type { LakehouseMcpConfig } from './config.js';

type Selection = { snapshotId?: bigint; ref?: string };
type Pinned = { table: RestTable; snapshotId: bigint };
export interface Pair {
  first: Pinned;
  second: Pinned;
  response: { snapshotId: string; secondTable: { identifier: TableIdentifier; snapshotId: string } };
}

export function pin(table: RestTable, selection: Selection): Pinned {
  const snapshot = selectSnapshot(table.metadata, selection);
  if (!snapshot) throw new Error('Each selected table needs a retained snapshot.');
  return { table, snapshotId: snapshot['snapshot-id'] };
}

export async function pinPair(
  catalog: RestCatalog,
  firstIdentifier: TableIdentifier,
  firstTable: RestTable,
  selection: Selection,
  secondTable: { namespace: string[]; table: string; snapshotId?: string | undefined; ref?: string | undefined },
  signal: AbortSignal,
): Promise<Pair> {
  const { namespace, table, snapshotId, ref } = secondTable;
  if (snapshotId !== undefined && ref !== undefined) throw new Error('Choose either snapshotId or ref for secondTable.');
  const identifier = { namespace, name: table };
  const first = pin(firstTable, selection);
  // Both aliases of a self-join must observe the same catalog revision.
  const sameTable = firstIdentifier.name === table &&
    firstIdentifier.namespace.length === namespace.length &&
    namespace.every((part, index) => part === firstIdentifier.namespace[index]);
  const secondTableView = sameTable ? firstTable : await catalog.loadTable(identifier, { signal });
  const second = pin(secondTableView, {
    ...(snapshotId !== undefined && { snapshotId: BigInt(snapshotId) }),
    ...(ref !== undefined && { ref }),
  });
  signal.throwIfAborted();
  return {
    first, second,
    response: {
      snapshotId: String(first.snapshotId),
      secondTable: { identifier, snapshotId: String(second.snapshotId) },
    },
  };
}

// Engines predating comparison limits can safely use the Cartesian upper bound
// for one direct, two-input hash join. Keep nested and expanding plans gated.
export function basicJoin(plan: PlanStep, sql: string): boolean {
  if (!/^[a-z0-9_.,*=\s;]+$/i.test(sql)) return false;
  let node = plan;
  while (['Project', 'Sort', 'Limit', 'Filter'].includes(node.operator) && node.inputs?.length === 1) {
    node = node.inputs[0]!;
  }
  if (node.operator !== 'HashJoin' || node.inputs?.length !== 2) return false;
  const names = new Set(node.inputs.map((input) =>
    input.operator === 'Scan' && !input.inputs?.length ? input.detail?.split(' ')[0]?.toLowerCase() : undefined));
  return names.has('lakehouse_table') && names.has('lakehouse_second');
}

export function registerPair(
  session: SqlSession, pair: Pair, config: LakehouseMcpConfig, nativeJoinLimit: boolean,
): SqlSession {
  const source = ({ table, snapshotId }: Pinned) => icebergSource(table, { snapshotId, useSnapshotSchema: true });
  return registerSources(session, source(pair.first), source(pair.second), config, nativeJoinLimit);
}

export function registerSources(
  session: SqlSession, first: TableProvider, second: TableProvider, config: LakehouseMcpConfig, nativeJoinLimit: boolean,
): SqlSession {
  const counts: [number, number] = [0, 0];
  function provider(source: TableProvider, index: 0 | 1): TableProvider {
    // Expose only data columns and the pinned scan. SQL cannot rebind a ref
    // or access the source's metadata tables through either registration.
    return {
      columns: source.columns.filter((column) => !column.hidden),
      async *scan(request) {
        for await (const batch of source.scan(request)) {
          request.signal?.throwIfAborted();
          counts[index] += batch.rowCount;
          if (counts[0] + counts[1] > config.maxScannedRows) {
            throw new SqlError('LIMIT_EXCEEDED', `Combined scan exceeds the limit of ${config.maxScannedRows} rows.`);
          }
          if (!nativeJoinLimit && counts[0] * counts[1] > config.maxJoinComparisons) {
            throw new SqlError('LIMIT_EXCEEDED', `Join exceeds the comparison limit of ${config.maxJoinComparisons}.`);
          }
          yield batch;
        }
      },
    };
  }
  return session.register('lakehouse_table', provider(first, 0))
    .register('lakehouse_second', provider(second, 1));
}
