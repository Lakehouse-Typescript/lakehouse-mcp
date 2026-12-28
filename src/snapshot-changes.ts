import type { RestTable } from 'iceberg-typescript/rest';
import type { LakehouseMcpConfig } from './config.js';

type Snapshot = NonNullable<RestTable['metadata']['snapshots']>[number];

function total(snapshot: Snapshot, key: string): bigint {
  const value = snapshot.summary?.[key];
  if (typeof value !== 'string' || !/^\d{1,19}$/.test(value)) {
    throw new Error(`Cannot bound the change scan without a valid ${key} summary.`);
  }
  return BigInt(value);
}

// The changelog iterator limits emitted images after diffing. Bound the work
// before opening it, charging both sides of every transition in the lineage.
export function checkChangeRange(
  table: Pick<RestTable, 'metadata'>, from: bigint, to: bigint,
  config: Pick<LakehouseMcpConfig, 'maxScannedRows' | 'maxWorkingMemoryBytes'>,
  signal: AbortSignal,
) {
  const byId = new Map(table.metadata.snapshots?.map((s) => [s['snapshot-id'], s]));
  if (!byId.has(from) || !byId.has(to)) throw new Error('Choose two retained snapshot IDs.');
  let rows = 0n;
  let current = byId.get(to)!;
  const seen = new Set<bigint>();
  while (current['snapshot-id'] !== from) {
    signal.throwIfAborted();
    const id = current['snapshot-id'];
    const parentId = current['parent-snapshot-id'];
    const parent = parentId === undefined ? undefined : byId.get(parentId);
    if (!parent || seen.has(id)) throw new Error('The from snapshot must be an ancestor of to.');
    seen.add(id);
    let bytes = 0n;
    for (const snapshot of [parent, current]) {
      const records = total(snapshot, 'total-records');
      rows += records;
      if (table.metadata['format-version'] !== 1 && total(snapshot, 'total-delete-files') > 0n) {
        rows += total(snapshot, 'total-position-deletes') + total(snapshot, 'total-equality-deletes');
      }
      bytes += total(snapshot, 'total-files-size') + records * 128n;
    }
    if (rows > BigInt(config.maxScannedRows)) throw new Error('Change scan exceeds the scanned row limit.');
    if (bytes > BigInt(config.maxWorkingMemoryBytes)) throw new Error('Change scan exceeds the working memory estimate.');
    current = parent;
  }
}
