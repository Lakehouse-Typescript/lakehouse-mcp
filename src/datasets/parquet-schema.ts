import {
  binary, date, decimal, time, timestamp, type Column, type IcebergColumn, type SqlType, type SqlValue,
} from 'iceberg-sql';
import type { ParquetFileLayout } from 'parquet-typescript';

type Element = ParquetFileLayout['tree']['element'];

const primitives = new Map<string, SqlType>([
  ['BOOLEAN', 'boolean'], ['INT32', 'integer'], ['INT64', 'bigint'],
  ['FLOAT', 'double'], ['DOUBLE', 'double'], ['BYTE_ARRAY', 'binary'],
  ['FIXED_LEN_BYTE_ARRAY', 'binary'],
]);

const annotations = new Map<string, SqlType>([
  ['UTF8', 'string'], ['STRING', 'string'], ['UUID', 'string'],
  ['DATE', 'date'], ['FLOAT16', 'double'], ['NULL', 'unknown'],
  ['INT_8', 'integer'], ['INT_16', 'integer'], ['INT_32', 'integer'], ['INT_64', 'bigint'],
  ['UINT_8', 'integer'], ['UINT_16', 'integer'], ['UINT_32', 'bigint'], ['UINT_64', 'decimal'],
  ['TIME_MILLIS', 'time'], ['TIME_MICROS', 'time'],
  ['TIMESTAMP_MILLIS', 'timestamptz'], ['TIMESTAMP_MICROS', 'timestamptz'],
]);

function sqlType(element: Element): SqlType | undefined {
  const { logical_type: logical, converted_type: converted, type } = element;
  if (!type || element.unsupportedLogicalType || element.repetition_type === 'REPEATED') {
    return;
  }
  if (logical?.type === 'INTEGER') {
    if (logical.bitWidth === 64) {
      return logical.isSigned ? 'bigint' : 'decimal';
    }
    if ([8, 16, 32].includes(logical.bitWidth)) {
      return !logical.isSigned && logical.bitWidth === 32 ? 'bigint' : 'integer';
    }
    return;
  }
  if (logical?.type === 'TIMESTAMP') {
    return logical.isAdjustedToUTC ? 'timestamptz' : 'timestamp';
  }
  if (logical?.type === 'TIME') {
    return !logical.isAdjustedToUTC && logical.unit !== 'NANOS' ? 'time' : undefined;
  }
  const annotation = logical?.type ?? converted;
  if (annotation === 'DECIMAL') {
    return 'decimal';
  }
  return annotation === undefined ? primitives.get(type) : annotations.get(annotation);
}

function decimalType(element: Element) {
  const logical = element.logical_type;
  if (logical?.type === 'INTEGER' || element.converted_type === 'UINT_64') {
    return 'decimal(20,0)';
  }
  const { precision, scale } = logical?.type === 'DECIMAL' ? logical : element;
  if (!precision || precision < 1 || precision > 38 || scale === undefined || scale < 0 || scale > precision) {
    throw new Error('Parquet decimals require 0 <= scale <= precision <= 38.');
  }
  return `decimal(${precision},${scale})`;
}

export function parquetSchema(tree: ParquetFileLayout['tree']) {
  const names = new Set<string>();
  const nanos = new Set<string>();
  const columns = new Map<string, IcebergColumn>();
  for (const { element } of tree.children) {
    const { name, logical_type: logical } = element;
    if (!name || names.has(name.toLowerCase())) {
      throw new Error('Parquet column names must be nonempty and unique ignoring case.');
    }
    names.add(name.toLowerCase());
    const type = sqlType(element);
    if (!type) {
      throw new Error('Unsupported Parquet column type. Use flat scalar columns.');
    }
    // The reader normalizes millisecond timestamps to microseconds and preserves nanos.
    if (logical?.type === 'TIMESTAMP' && logical.unit === 'NANOS') {
      nanos.add(name);
    }
    columns.set(name, {
      name, type, nullable: element.repetition_type !== 'REQUIRED',
      ...(type === 'decimal' && { icebergType: decimalType(element) }),
    });
  }
  if (!columns.size) {
    throw new Error('A Parquet dataset needs at least one column.');
  }
  return { columns, nanos };
}

export function parquetValue(column: Column, value: unknown, nanos: boolean): SqlValue {
  const { type } = column;
  if (value === null && column.nullable) {
    return null;
  }
  if (typeof value === 'number') {
    if (type === 'date') {
      return date(value);
    }
    if (type === 'bigint' && Number.isSafeInteger(value)) {
      return BigInt(value);
    }
    if (type === 'integer' || type === 'double') {
      return value;
    }
  }
  if (typeof value === 'bigint') {
    if (type === 'time') {
      return time(value);
    }
    if (type === 'timestamp' || type === 'timestamptz') {
      return timestamp(nanos ? value : value * 1000n, type === 'timestamptz');
    }
    if (type === 'bigint') {
      return value;
    }
  }
  if (type === 'decimal' && (typeof value === 'string' || typeof value === 'bigint')) {
    return decimal(value);
  }
  if (type === 'binary' && value instanceof Uint8Array) {
    return binary(value);
  }
  if ((type === 'boolean' && typeof value === 'boolean') ||
      (type === 'string' && typeof value === 'string')) {
    return value;
  }
  throw new Error('Parquet value does not match the declared column type.');
}
