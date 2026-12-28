import { selectSnapshot } from 'iceberg-typescript/metadata';
import type { RestTable } from 'iceberg-typescript/rest';
import type { PlanStep } from 'iceberg-sql';
import type { Pair } from './pinned.js';
import { isWholeTableCount, metadataRowCount } from './metadata-count.js';

export function estimateCost(
  table: RestTable, selection: { snapshotId?: bigint; ref?: string }, pair: Pair | undefined,
  plan: PlanStep, sql: string, maxScannedRows: number,
) {
  const metadataOnly = !pair && isWholeTableCount(sql) && metadataRowCount(table, selection) !== undefined;
  const pending = [plan];
  const scans: string[] = [];
  while (pending.length) {
    const node = pending.pop()!;
    if (node.operator === 'Scan') scans.push(node.detail?.split(' ')[0]?.toLowerCase() ?? '');
    if (node.inputs) pending.push(...node.inputs);
  }
  const inputs = (pair ? [pair.first, pair.second] : [{ table, ...selection }]).map((input, index) => {
    const alias = index === 0 ? 'lakehouse_table' : 'lakehouse_second';
    const snapshot = selectSnapshot(input.table.metadata, index === 0 && !pair ? selection : { snapshotId: input.snapshotId! });
    const metric = (name: string) => {
      if (!snapshot) return 0n;
      const value = snapshot.summary?.[name];
      return value && /^\d{1,19}$/.test(value) ? BigInt(value) : null;
    };
    return {
      alias, snapshotId: snapshot?.['snapshot-id'] ?? null,
      scans: metadataOnly ? 0 : scans.filter(name => name === alias).length,
      dataRows: metric('total-records'), dataFiles: metric('total-data-files'),
      deleteFiles: metric('total-delete-files'), fileBytes: metric('total-files-size'),
    };
  });
  function sum(field: 'dataRows' | 'fileBytes') {
    if (metadataOnly) return 0n;
    if (inputs.reduce((sum, input) => sum + input.scans, 0) !== scans.length || !scans.length) return null;
    let total = 0n;
    for (const input of inputs) {
      if (!input.scans) continue;
      if (input[field] === null) return null;
      total += input[field] * BigInt(input.scans);
    }
    return total;
  }
  const estimatedRows = sum('dataRows');
  return {
    basis: metadataOnly ? 'metadata_only' : 'snapshot_totals_before_pruning',
    inputs, estimatedRows, estimatedBytes: sum('fileBytes'), maxScannedRows,
    exceedsRowBudget: estimatedRows === null ? null : estimatedRows > BigInt(maxScannedRows),
  };
}
