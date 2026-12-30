import {
  columnVector, type Column, type IcebergColumn, type SqlColumnBatch, type SqlValue, type TableProvider,
} from 'iceberg-sql';
import {
  readParquetLayout, streamParquet, type ParquetFileLayout, type ParquetReadLimits,
} from 'parquet-typescript';
import { parquetSchema, parquetValue } from './parquet-schema.js';
import type { DatasetContext, DatasetFile } from './types.js';

interface Part {
  readonly file: DatasetFile;
  readonly rows: bigint;
  readonly nanos: ReadonlySet<string>;
}

function checkedRows(metadata: ParquetFileLayout['metadata'], expected?: number): bigint {
  let rows = 0n;
  for (const group of metadata.row_groups) {
    if (group.num_rows < 0n) {
      throw new Error('Invalid Parquet row group size.');
    }
    rows += group.num_rows;
  }
  if (metadata.num_rows !== rows) {
    throw new Error('Parquet row count disagrees with its row groups.');
  }
  if (expected !== undefined && (!Number.isSafeInteger(expected) || BigInt(expected) !== rows)) {
    throw new Error('Parquet row count does not match the publication receipt.');
  }
  return rows;
}

function mergeColumns(columns: IcebergColumn[], next: ReadonlyMap<string, IcebergColumn>) {
  if (!columns.length) {
    return [...next.values()];
  }
  if (columns.length !== next.size) {
    throw new Error('Parquet files have incompatible schemas.');
  }
  return columns.map(column => {
    const other = next.get(column.name);
    if (!other || other.type !== column.type || other.icebergType !== column.icebergType) {
      throw new Error('Parquet files have incompatible schemas.');
    }
    return other.nullable && !column.nullable ? other : column;
  });
}

function rowBytes(row: Record<string, unknown>, columns: readonly Column[]) {
  let bytes = 32 * columns.length;
  for (const { name } of columns) {
    const value = row[name];
    if (typeof value === 'string') {
      bytes += value.length * 2;
    } else if (value instanceof Uint8Array) {
      bytes += value.byteLength;
    }
  }
  return bytes;
}

interface Scan {
  columns: readonly Column[];
  signal: AbortSignal;
  readLimits: ParquetReadLimits;
  batchRows: number;
  batchBytes: number;
}

async function* scanPart(part: Part, scan: Scan): AsyncGenerator<SqlColumnBatch> {
  const { signal, columns, batchBytes, batchRows, readLimits } = scan;
  const names = columns.map(column => column.name);
  const nanos = names.map(name => part.nanos.has(name));
  const rows = streamParquet(part.file, { columns: names, signal, readLimits, rowGroupConcurrency: 1 });
  let values = columns.map((): SqlValue[] => []);
  let bytes = 0;
  let count = 0;
  let seen = 0n;
  for await (const row of rows) {
    signal.throwIfAborted();
    const size = rowBytes(row, columns);
    if (size > batchBytes) {
      throw new Error('A Parquet row exceeds the dataset working memory budget.');
    }
    if (count && bytes + size > batchBytes) {
      yield { rowCount: count, vectors: values.map(columnVector) };
      signal.throwIfAborted();
      values = columns.map((): SqlValue[] => []);
      count = bytes = 0;
    }
    for (let i = 0; i < columns.length; i++) {
      const column = columns[i]!;
      values[i]!.push(parquetValue(column, row[column.name], nanos[i]!));
    }
    bytes += size;
    count++;
    seen++;
    if (count === batchRows) {
      yield { rowCount: count, vectors: values.map(columnVector) };
      signal.throwIfAborted();
      values = columns.map((): SqlValue[] => []);
      count = bytes = 0;
    }
  }
  signal.throwIfAborted();
  if (seen !== part.rows) {
    throw new Error('Parquet scan disagrees with the declared row count.');
  }
  if (count) {
    yield { rowCount: count, vectors: values.map(columnVector) };
  }
}

export async function openParquet(
  files: readonly DatasetFile[], context: DatasetContext,
): Promise<{ provider: TableProvider; rowCount: bigint }> {
  const { signal, maxWorkingMemoryBytes } = context;
  signal.throwIfAborted();
  if (!files.length) {
    throw new Error('A Parquet dataset needs at least one file.');
  }
  if (!Number.isSafeInteger(context.maxScannedRows) || context.maxScannedRows < 1) {
    throw new RangeError('Parquet scans require a positive row budget.');
  }
  const batchRows = Math.min(1024, context.maxScannedRows);
  const batchBytes = Math.floor(maxWorkingMemoryBytes / 4);
  // Split the budget across range reads, read-ahead, page decoding and SQL output.
  const readLimits: ParquetReadLimits = {
    parquetFooterBytes: batchBytes, inFlightReadBytes: batchBytes,
    readAheadBufferBytes: batchBytes, parquetStoredPageBytes: batchBytes,
    parquetDecodedPageBytes: batchBytes, parquetPageValues: Math.floor(batchBytes / 8),
  };
  const parts: Part[] = [];
  let columns: IcebergColumn[] = [];
  let rowCount = 0n;
  for (const file of files) {
    const { metadata, tree } = await readParquetLayout(file, { signal, readLimits });
    const rows = checkedRows(metadata, file.expectedRows);
    const schema = parquetSchema(tree);
    columns = mergeColumns(columns, schema.columns);
    parts.push({ file, rows, nanos: schema.nanos });
    rowCount += rows;
  }

  const byName = new Map(columns.map(column => [column.name, column]));
  const provider: TableProvider = {
    columns,
    async *scan(request) {
      const active = request.signal ? AbortSignal.any([signal, request.signal]) : signal;
      active.throwIfAborted();
      if (!request.columns.length) {
        // Keep metadata-only scans visible to the server's shared scanned-row limit.
        for (let left = rowCount; left > 0n; left -= BigInt(batchRows)) {
          active.throwIfAborted();
          yield { rowCount: Math.min(batchRows, Number(left)), vectors: [] };
        }
        return;
      }
      const projected = request.columns.map(({ name }) => {
        const column = byName.get(name);
        if (!column) {
          throw new Error('Unknown Parquet column.');
        }
        return column;
      });
      for (const part of parts) {
        active.throwIfAborted();
        if (part.rows) {
          yield* scanPart(part, { columns: projected, signal: active, readLimits, batchRows, batchBytes });
        }
      }
    },
  };
  return { provider, rowCount };
}
