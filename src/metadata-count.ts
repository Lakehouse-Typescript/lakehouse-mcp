import { selectSnapshot } from 'iceberg-typescript/metadata';
import type { RestTable } from 'iceberg-typescript/rest';

// Keep the accepted form narrow. The SQL session still validates the statement.
export function isWholeTableCount(sql: string): boolean {
  return /^\s*select\s+count\s*\(\s*\*\s*\)(?:\s+(?:as\s+)?[a-z_][a-z0-9_]*)?\s+from\s+lakehouse_table\s*;?\s*$/i.test(sql);
}

export function metadataRowCount(
  table: Pick<RestTable, 'metadata'>,
  selection: { snapshotId?: bigint; ref?: string },
): bigint | undefined {
  const snapshot = selectSnapshot(table.metadata, selection);
  if (!snapshot) return 0n;
  const summary = snapshot.summary;
  if (table.metadata['format-version'] !== 1 && !/^0+$/.test(summary?.['total-delete-files'] ?? '')) {
    return undefined;
  }
  const records = summary?.['total-records'];
  if (records === undefined || !/^\d{1,19}$/.test(records)) return undefined;
  const count = BigInt(records);
  return count <= (1n << 63n) - 1n ? count : undefined;
}
