import {
  createIPCMessageReader, openIPCFileAsync, readIPCStream, schemaEquals,
  type DataType, type IPCReadOptions, type IPCRangeSource, type RecordBatch,
  type Schema, type Vector,
} from 'arrow-typescript';
import {
  binary, date, decimal, time, timestamp,
  type ColumnVector, type IcebergColumn, type SqlValue, type TableProvider,
} from 'iceberg-sql';
import { checkRange } from './files-range.js';
import type { DatasetContext, DatasetFile } from './types.js';

export { encodeArrow } from './arrow-encode.js';

const nanos = { s: 1_000_000_000n, ms: 1_000_000n, us: 1000n, ns: 1n };

interface Conversion {
  type: IcebergColumn['type'];
  icebergType?: string;
  read(value: unknown): SqlValue;
}

function readDate64(value: unknown) {
  const millis = value as bigint;
  if (millis % 86_400_000n !== 0n) {
    throw new Error('Arrow date64 values must be whole days.');
  }
  return date(Number(millis / 86_400_000n));
}

function conversion(type: DataType): Conversion {
  if (typeof type === 'object') {
    return logical(type);
  }
  switch (type) {
    case 'null':
      return { type: 'unknown', read: () => null };
    case 'bool':
      return { type: 'boolean', read: (v) => v as boolean };
    case 'int8': case 'int16': case 'int32': case 'uint8': case 'uint16':
      return { type: 'integer', read: (v) => v as number };
    case 'float16': case 'float32': case 'float64':
      return { type: 'double', read: (v) => v as number };
    case 'uint32':
      return { type: 'bigint', read: (v) => BigInt(v as number) };
    case 'int64':
      return { type: 'bigint', read: (v) => v as bigint };
    case 'uint64':
      return { type: 'decimal', icebergType: 'decimal(20,0)', read: (v) => decimal(v as bigint) };
    case 'utf8': case 'largeUtf8': case 'utf8View':
      return { type: 'string', read: (v) => v as string };
    case 'binary': case 'largeBinary': case 'binaryView':
      return { type: 'binary', read: (v) => binary(v as Uint8Array) };
    case 'date32':
      return { type: 'date', read: (v) => date(v as number) };
    case 'date64':
      return { type: 'date', read: readDate64 };
  }
}

function logical(type: Exclude<DataType, string>): Conversion {
  switch (type.kind) {
    case 'fixedSizeBinary':
      return { type: 'binary', read: (v) => binary(v as Uint8Array) };
    case 'decimal':
      if (type.scale < 0 || type.scale > type.precision || type.precision > 38) {
        throw new Error('Arrow decimal requires 0 <= scale <= precision <= 38 for SQL.');
      }
      return {
        type: 'decimal', icebergType: `decimal(${type.precision},${type.scale})`,
        read: (v) => decimal(v as bigint, type.scale),
      };
    case 'timestamp': {
      const zoned = Boolean(type.timezone);
      return {
        type: zoned ? 'timestamptz' : 'timestamp',
        read: (v) => timestamp((v as bigint) * nanos[type.unit], zoned),
      };
    }
    case 'time':
      return {
        type: 'time',
        read(v) {
          const ns = BigInt(v as number | bigint) * nanos[type.unit];
          if (ns % 1000n !== 0n) {
            throw new Error('SQL time supports microsecond precision.');
          }
          return time(ns / 1000n);
        },
      };
    default:
      throw new Error(`Unsupported Arrow dataset type: ${type.kind}.`);
  }
}

function sqlColumns(schema: Schema): IcebergColumn[] {
  const names = new Set<string>();
  if (!schema.fields.length) {
    throw new Error('An Arrow dataset needs at least one column.');
  }
  return schema.fields.map(({ name, type, nullable }) => {
    if (!name || names.has(name.toLowerCase())) {
      throw new Error('Arrow column names must be nonempty and unique ignoring case.');
    }
    names.add(name.toLowerCase());
    const sql = conversion(type);
    return { name, type: sql.type, nullable, ...(sql.icebergType && { icebergType: sql.icebergType }) };
  });
}

function sqlVector(vector: Vector, offset: number): ColumnVector {
  const { read } = conversion(vector.type);
  return {
    get(index) {
      const value = vector.get(index + offset);
      return value === null ? null : read(value);
    },
  };
}

function source(file: DatasetFile, context: DatasetContext) {
  return {
    size: file.size,
    async readAt(offset: number, length: number) {
      const signal = checkRange(context, file.size, offset, length);
      const bytes = await file.read(offset, length, signal);
      signal.throwIfAborted();
      if (bytes.byteLength !== length) {
        throw new Error('Incomplete Arrow range read.');
      }
      return bytes;
    },
  };
}

// The schema and zero-column count use separate readers. Reuse the index ranges
// within this file's preflight without retaining footers across the dataset.
function indexSource(input: IPCRangeSource, prefix: Uint8Array, limit: number, signal: AbortSignal) {
  const ranges = new Map([[0, prefix]]);
  return {
    size: input.size,
    async readAt(offset: number, length: number) {
      signal.throwIfAborted();
      const cached = ranges.get(offset);
      if (cached && length <= cached.byteLength) {
        return cached.subarray(0, length);
      }
      const bytes = await input.readAt(offset, length);
      if (length <= limit && ranges.size < 3) {
        ranges.set(offset, bytes);
        limit -= length;
      }
      return bytes;
    },
  };
}

// Read the stream schema separately so streams with no record batches retain their types.
async function streamSchema(input: IPCRangeSource, prefix: Uint8Array, limit: number) {
  const view = new DataView(prefix.buffer, prefix.byteOffset, prefix.byteLength);
  const first = view.getInt32(0, true);
  const length = first === -1 ? view.getInt32(4, true) : first;
  if (length <= 0 || length > limit) {
    throw new RangeError('Invalid Arrow schema length or metadata limit exceeded.');
  }
  const header = await input.readAt(first === -1 ? 8 : 4, length);
  const reader = createIPCMessageReader({ maxMetadataBytes: limit, maxBodyBytes: 0 });
  reader.read(header, new Uint8Array());
  if (!reader.schema) {
    throw new Error('Arrow stream is missing its schema.');
  }
  return reader.schema;
}

async function* chunks(input: IPCRangeSource, limit: number) {
  const size = Math.min(limit, 64 * 1024);
  for (let offset = 0; offset < input.size; offset += size) {
    yield await input.readAt(offset, Math.min(size, input.size - offset));
  }
}

async function* batches(
  input: IPCRangeSource, isFile: boolean, options: IPCReadOptions, limit: number,
): AsyncGenerator<RecordBatch> {
  if (isFile) {
    // A projected batch can be small even when the full body spans many megabytes.
    // Bound all fetched ranges together, including compressed buffers and metadata.
    let remaining = 2 * limit;
    const reader = await openIPCFileAsync({
      size: input.size,
      readAt(offset, length) {
        remaining -= length;
        if (remaining < 0) {
          throw new RangeError('Arrow projected buffers exceed the working memory limit.');
        }
        return input.readAt(offset, length);
      },
    }, { ...options, maxBodyBytes: input.size });
    for (let index = 0; index < reader.numRecordBatches; index++) {
      remaining = 2 * limit;
      yield await reader.readBatch(index);
    }
  } else {
    yield* readIPCStream(chunks(input, limit), options);
  }
}

export async function openArrow(
  files: readonly DatasetFile[], context: DatasetContext,
): Promise<{ provider: TableProvider; rowCount: bigint }> {
  context.signal.throwIfAborted();
  const limit = Math.floor(context.maxWorkingMemoryBytes / 4);
  const batchRows = Math.min(1024, context.maxScannedRows);
  if (limit < 8 || batchRows < 1) {
    throw new RangeError('Arrow dataset memory or row limit is too small.');
  }
  const limits = { maxBodyBytes: limit, maxMetadataBytes: limit, maxDecodedBytes: limit };
  const parts: { file: DatasetFile; isFile: boolean; rows: bigint }[] = [];
  let schema: Schema | undefined;
  let rowCount = 0n;
  for (const file of files) {
    const data = source(file, context);
    const prefix = await data.readAt(0, 8);
    const isFile = Buffer.from(prefix).toString('latin1', 0, 6) === 'ARROW1';
    const input = isFile ? indexSource(data, prefix, limit, context.signal) : data;
    const current = isFile
      ? (await openIPCFileAsync(input, limits)).schema
      : await streamSchema(input, prefix, limit);
    if (schema && !schemaEquals(schema.fields, current.fields)) {
      throw new Error('Arrow dataset files must share the same schema.');
    }
    schema ??= current;
    let rows = 0n;
    for await (const batch of batches(input, isFile, { ...limits, columns: [] }, limit)) {
      context.signal.throwIfAborted();
      rows += BigInt(batch.numRows);
    }
    if (file.expectedRows !== undefined && (!Number.isSafeInteger(file.expectedRows) || rows !== BigInt(file.expectedRows))) {
      throw new Error('Arrow row count does not match the publication receipt.');
    }
    rowCount += rows;
    parts.push({ file, isFile, rows });
  }
  if (!schema) {
    throw new Error('An Arrow dataset requires at least one file.');
  }
  const provider: TableProvider = {
    columns: sqlColumns(schema),
    async *scan(request) {
      const signal = request.signal ? AbortSignal.any([request.signal, context.signal]) : context.signal;
      signal.throwIfAborted();
      if (!request.columns.length) {
        for (let left = rowCount; left > 0n; left -= BigInt(batchRows)) {
          signal.throwIfAborted();
          yield { rowCount: Math.min(batchRows, Number(left)), vectors: [] };
        }
        return;
      }
      const options = { ...limits, columns: request.columns.map(({ name }) => name) };
      for (const { file, isFile, rows } of parts) {
        const input = source(file, { ...context, signal });
        let seen = 0n;
        for await (const batch of batches(input, isFile, options, limit)) {
          seen += BigInt(batch.numRows);
          for (let offset = 0; offset < batch.numRows; offset += batchRows) {
            signal.throwIfAborted();
            yield {
              rowCount: Math.min(batchRows, batch.numRows - offset),
              vectors: batch.columns.map((vector) => sqlVector(vector, offset)),
            };
          }
        }
        if (seen !== rows) {
          throw new Error('Arrow scan disagrees with the declared row count.');
        }
      }
    },
  };
  return { provider, rowCount };
}
