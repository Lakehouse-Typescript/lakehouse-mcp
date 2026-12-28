import type { RestCatalog, RestTable, TableIdentifier } from 'iceberg-typescript/rest';
import type { LakehouseMcpConfig } from './config.js';

type Snapshot = NonNullable<RestTable['metadata']['snapshots']>[number];
type Limits = Pick<LakehouseMcpConfig, 'maxScannedRows' | 'maxWorkingMemoryBytes'>;
type Append = { from: bigint; to: bigint; records: bigint; bytes: bigint };

function total(snapshot: Snapshot, key: string): bigint {
  const value = snapshot.summary?.[key];
  if (typeof value !== 'string' || !/^\d{1,19}$/.test(value)) {
    throw new Error(`Cannot bound the change scan without a valid ${key} summary.`);
  }
  return BigInt(value);
}

function append(parent: Snapshot, current: Snapshot, v1: boolean): Append | undefined {
  if (current.summary?.operation !== 'append') return;
  if (!v1 && [parent, current].some(s => s.summary?.['total-delete-files'] !== '0')) return;
  for (const key of [
    'deleted-records', 'deleted-data-files', 'removed-files-size', 'added-delete-files', 'removed-delete-files',
    'added-position-deletes', 'removed-position-deletes', 'added-equality-deletes', 'removed-equality-deletes',
    'added-position-delete-files', 'removed-position-delete-files', 'added-equality-delete-files',
    'removed-equality-delete-files', 'added-dvs', 'removed-dvs',
  ]) {
    if ((current.summary[key] ?? '0') !== '0') return;
  }
  const records = total(current, 'total-records') - total(parent, 'total-records');
  const bytes = total(current, 'total-files-size') - total(parent, 'total-files-size');
  if (records < 0n || bytes < 0n ||
      current.summary['added-records'] !== String(records) ||
      current.summary['added-files-size'] !== String(bytes)) return;
  return { from: parent['snapshot-id'], to: current['snapshot-id'], records, bytes };
}

// Validate the entire range before yielding a page. One ambiguous transition
// makes the entire request use the conservative logical-diff path.
export function checkChangeRange(
  table: Pick<RestTable, 'metadata'>, from: bigint, to: bigint, config: Limits, signal: AbortSignal,
): Append[] | undefined {
  const byId = new Map(table.metadata.snapshots?.map((s) => [s['snapshot-id'], s]));
  if (!byId.has(from) || !byId.has(to)) throw new Error('Choose two retained snapshot IDs.');
  const v1 = table.metadata['format-version'] === 1;
  const steps: [Snapshot, Snapshot][] = [];
  let current = byId.get(to)!;
  const seen = new Set<bigint>();
  while (current['snapshot-id'] !== from) {
    signal.throwIfAborted();
    const id = current['snapshot-id'];
    const parentId = current['parent-snapshot-id'];
    const parent = parentId === undefined ? undefined : byId.get(parentId);
    if (!parent || seen.has(id)) throw new Error('The from snapshot must be an ancestor of to.');
    seen.add(id);
    steps.push([parent, current]);
    current = parent;
  }
  const appends = steps.reverse().map(([before, after]) => append(before, after, v1));
  const incremental = appends.every(step => step !== undefined);
  let rows = 0n;
  for (const [index, pair] of steps.entries()) {
    const step = incremental && appends[index];
    let bytes = 0n;
    if (step) {
      rows += step.records;
      bytes = step.bytes + step.records * 128n;
    } else {
      for (const snapshot of pair) {
        const records = total(snapshot, 'total-records');
        rows += records;
        if (!v1 && total(snapshot, 'total-delete-files') > 0n) {
          rows += total(snapshot, 'total-position-deletes') + total(snapshot, 'total-equality-deletes');
        }
        bytes += total(snapshot, 'total-files-size') + records * 128n;
      }
    }
    if (rows > BigInt(config.maxScannedRows)) throw new Error('Change scan exceeds the scanned row limit.');
    if (bytes > BigInt(config.maxWorkingMemoryBytes)) throw new Error('Change scan exceeds the working memory estimate.');
  }
  return incremental ? appends : undefined;
}

export async function* scanChangeRange(
  catalog: RestCatalog, id: TableIdentifier, from: bigint, to: bigint, appends: Append[] | undefined,
  columns: string[] | undefined, identifiers: string[] | undefined, limit: number, bytes: number,
  signal: AbortSignal,
): AsyncGenerator<{ type: string; row: object; ordinal: number; snapshotId: bigint }> {
  const options = {
    signal, fileConcurrency: 1, rowGroupConcurrency: 1,
    ...(columns && { columns: columns.map(name => [name]) }),
    readLimits: {
      inFlightReadBytes: bytes, equalityDeleteKeyBytes: bytes, parquetFooterBytes: bytes,
      parquetStoredPageBytes: bytes, parquetDecodedPageBytes: bytes, avroDecodedBlockBytes: bytes,
      orcDecodedStreamBytes: bytes, puffinBlobBytes: bytes,
    },
  };
  if (!appends) {
    yield* catalog.scanChanges(id, {
      ...options, limit, fromSnapshotExclusive: from, toSnapshot: to, mode: 'logical',
      ...(identifiers && { identifierColumns: identifiers.map(name => [name]), computeUpdates: true }),
    });
    return;
  }
  for (const [ordinal, step] of appends.entries()) {
    signal.throwIfAborted();
    const range = { ...options, fromSnapshotExclusive: step.from, toSnapshot: step.to, planning: 'client' as const };
    const records = step.records;
    let read = 0n;
    for await (const row of catalog.scanAppends(id, { ...range, limit })) {
      signal.throwIfAborted();
      if (++read > records) throw new Error('Append scan exceeds the recorded row count.');
      yield { type: 'INSERT' as const, row, ordinal, snapshotId: step.to };
      if (--limit === 0) return;
    }
    if (read !== records) throw new Error('Incomplete append scan.');
  }
}
