import { SqlSession, validateSqlLimits, type SqlRow, type PlanStep } from 'iceberg-sql';
import type { LakehouseMcpConfig } from './config.js';
import { ArrowPayload, ResponseRows, ResponseSizeError } from './format.js';
import { sqlJsonValue } from './sql-values.js';
import { basicJoin } from './pinned.js';
import { checkArrowColumns, encodeArrow } from './datasets/arrow-encode.js';

export const supportsJoinLimit = (() => {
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
    if (/join|subquer|unnest/i.test(step.operator)) {
      return true;
    }
    if (step.operator === 'Scan' && ++scans > 1) {
      return true;
    }
    if (step.inputs) {
      pending.push(...step.inputs);
    }
  }
  return false;
}

export function newSession(config: LakehouseMcpConfig, maxSqlLength = config.maxSqlLength): SqlSession {
  return new SqlSession({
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
}

interface QueryOptions {
  maxRows: number;
  signal: AbortSignal;
  paired?: boolean;
  output?: 'json' | 'arrow' | undefined;
  metadataCount?: bigint | undefined;
}

export async function executeQuery(
  session: SqlSession, config: LakehouseMcpConfig, sql: string,
  { maxRows, signal, paired, output, metadataCount: count }: QueryOptions,
) {
  if (!supportsJoinLimit) {
    const plan = await session.explain(sql, { signal });
    if (requiresJoinLimit(plan) && !(paired && basicJoin(plan, sql))) {
      throw new Error('Join and subquery queries require an iceberg-sql version with join limits.');
    }
  }
  const result = await session.stream(sql, {
    signal,
    maxResultRows: maxRows + 1,
  });
  if (count !== undefined) {
    await result.rows.return();
  }
  const usedKeys = new Set<string>();
  const columns = result.columns.map(({ name, type }) => {
    let key = name;
    let suffix = 2;
    while (usedKeys.has(key)) {
      key = `${name}#${suffix}`;
      suffix += 1;
    }
    usedKeys.add(key);
    return { name, type, key };
  });
  if (output === 'arrow') {
    try {
      checkArrowColumns(columns);
    } catch (error) {
      await result.rows.return();
      throw error;
    }
  }
  const rows = new ResponseRows(config.maxResponseBytes);
  const arrowRows: SqlRow[] = [];
  let bufferedBytes = 0;
  let truncated = false;
  const rowsToRead = count === undefined ? result.rows : (async function* () { yield [count]; })();
  for await (const row of rowsToRead) {
    signal.throwIfAborted();
    if (rows.length + arrowRows.length === maxRows) {
      truncated = true;
      break;
    }
    if (output === 'arrow') {
      // Bound retained values while streaming. The codec checks the exact IPC size.
      bufferedBytes += 32 + row.length * 16;
      for (const value of row) {
        if (typeof value === 'string') {
          bufferedBytes += value.length * 2;
        }
        if (value && typeof value === 'object' && 'bytes' in value) {
          bufferedBytes += value.bytes.byteLength;
        }
      }
      if (bufferedBytes > config.maxWorkingMemoryBytes) {
        throw new Error('Arrow result exceeds working memory.');
      }
      arrowRows.push(row);
    } else {
      rows.pushJson(Object.fromEntries(
        columns.map(({ key }, i) => [key, sqlJsonValue(row[i] ?? null)]),
      ));
    }
  }
  signal.throwIfAborted();
  if (output === 'arrow') {
    const maxBytes = Math.min(config.maxWorkingMemoryBytes, Math.floor(config.maxResponseBytes * 3 / 4));
    try {
      const arrow = new ArrowPayload(encodeArrow(columns, arrowRows, maxBytes));
      return { columns, arrow, count: arrowRows.length, truncated };
    } catch (error) {
      if (error instanceof ResponseSizeError) {
        throw new ResponseSizeError(config.maxResponseBytes);
      }
      throw error;
    }
  }
  return { columns, rows, count: rows.length, truncated };
}
