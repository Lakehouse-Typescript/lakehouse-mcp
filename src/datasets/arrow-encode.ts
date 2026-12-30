import {
  RecordBatch, decimal, field, schema, tableToIPC, timestamp, vectorFromArray,
  type DataType, type TimeUnit,
} from 'arrow-typescript';
import type { SqlType, SqlValue } from 'iceberg-sql';
import { ResponseSizeError } from '../error-definitions.js';

type ResultColumn = { key: string; type: SqlType };
type Rows = readonly (readonly SqlValue[])[];
type Encoding = {
  type: DataType;
  width: number;
  convert?(value: NonNullable<SqlValue>): unknown;
};

function decimalEncoding(rows: Rows, index: number): Encoding {
  let scale = 0;
  for (const row of rows) {
    const value = row[index];
    if (value !== null && typeof value === 'object' && value.kind === 'decimal') {
      if (!Number.isInteger(value.scale) || value.scale < 0 || value.scale > 38) {
        throw new RangeError('Arrow decimal output requires a scale between 0 and 38.');
      }
      scale = Math.max(scale, value.scale);
    }
  }
  return {
    type: decimal(38, scale), width: 16,
    convert(value) {
      if (typeof value !== 'object' || value.kind !== 'decimal') {
        throw new TypeError('Expected a SQL decimal for Arrow output.');
      }
      return value.coefficient * 10n ** BigInt(scale - value.scale);
    },
  };
}

// Prefer nanoseconds, falling back to coarser ticks only if every value remains exact.
function timestampEncoding(rows: Rows, index: number, zoned: boolean): Encoding {
  const units: [TimeUnit, bigint][] = [['ns', 1n], ['us', 1000n], ['ms', 1_000_000n], ['s', 1_000_000_000n]];
  for (const [unit, tick] of units) {
    const fits = rows.every((row) => {
      const value = row[index];
      if (value === null) {
        return true;
      }
      if (typeof value !== 'object' || value.kind !== 'timestamp' || value.withTimeZone !== zoned) {
        throw new TypeError('Expected matching SQL timestamps for Arrow output.');
      }
      const ns = value.epochNanoseconds;
      return ns % tick === 0n && BigInt.asIntN(64, ns / tick) === ns / tick;
    });
    if (fits) {
      return {
        type: timestamp(unit, zoned ? 'UTC' : undefined), width: 8,
        convert(value) {
          if (typeof value === 'object' && value.kind === 'timestamp') {
            return value.epochNanoseconds / tick;
          }
          throw new TypeError('Expected a SQL timestamp for Arrow output.');
        },
      };
    }
  }
  throw new RangeError('Arrow timestamp output cannot preserve the full range and precision of this column.');
}

function encoding(type: SqlType, rows: Rows, index: number): Encoding {
  switch (type) {
    case 'unknown':
      return { type: 'null', width: 0 };
    case 'boolean':
      return { type: 'bool', width: 1 / 8 };
    case 'integer':
      return { type: 'int32', width: 4 };
    case 'bigint':
      return { type: 'int64', width: 8 };
    case 'double':
      return { type: 'float64', width: 8 };
    case 'string':
      return { type: 'utf8', width: 4 };
    case 'decimal':
      return decimalEncoding(rows, index);
    case 'timestamp': case 'timestamptz':
      return timestampEncoding(rows, index, type === 'timestamptz');
    case 'date':
      return { type: 'date32', width: 4, convert: (v) => {
        if (typeof v === 'object' && v.kind === 'date') {
          return v.day;
        }
        throw new TypeError('Expected a SQL date for Arrow output.');
      } };
    case 'time':
      return { type: { kind: 'time', unit: 'us' }, width: 8, convert: (v) => {
        if (typeof v === 'object' && v.kind === 'time') {
          return v.microseconds;
        }
        throw new TypeError('Expected a SQL time for Arrow output.');
      } };
    case 'binary':
      return { type: 'binary', width: 4, convert: (v) => {
        if (typeof v === 'object' && v.kind === 'binary') {
          return v.bytes;
        }
        throw new TypeError('Expected SQL binary data for Arrow output.');
      } };
    default:
      throw new TypeError(`Unsupported SQL type for Arrow output: ${type}. Select scalar columns or use JSON.`);
  }
}

/** Reject unsupported shapes before asking the engine to materialize their rows. */
export function checkArrowColumns(columns: readonly ResultColumn[]) {
  columns.forEach(({ type }, index) => encoding(type, [], index));
}

export function encodeArrow(columns: readonly ResultColumn[], rows: Rows, maxBytes: number): Uint8Array {
  let remaining = maxBytes;
  function charge(bytes: number) {
    remaining -= bytes;
    if (remaining < 0) {
      throw new ResponseSizeError(maxBytes);
    }
  }
  if (rows.some((row) => row.length !== columns.length)) {
    throw new TypeError('SQL row width does not match the Arrow output schema.');
  }
  const vectors = columns.map(({ key, type }, index) => {
    const spec = encoding(type, rows, index);
    charge(Buffer.byteLength(key) + Math.ceil(rows.length * spec.width));
    const values = rows.map((row) => {
      const value = row[index];
      if (value === undefined) {
        throw new TypeError('Missing SQL value for Arrow output.');
      }
      if (value === null) {
        return null;
      }
      const raw = spec.convert ? spec.convert(value) : value;
      if (typeof raw === 'string') {
        charge(Buffer.byteLength(raw));
      } else if (raw instanceof Uint8Array) {
        charge(raw.byteLength);
      }
      return raw;
    });
    return vectorFromArray(values, spec.type);
  });
  const fields = vectors.map(({ type }, index) => field(columns[index]!.key, type));
  const result = tableToIPC(new RecordBatch(schema(fields), vectors, rows.length), 'stream');
  if (result.byteLength > maxBytes) {
    throw new ResponseSizeError(maxBytes);
  }
  return result;
}
