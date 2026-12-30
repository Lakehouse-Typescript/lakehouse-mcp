import { formatDate, formatDecimal, formatInterval, formatTimestamp } from 'iceberg-sql';
import type { SqlValue } from 'iceberg-sql';
import type { JsonValue } from './format.js';

function base64(bytes: Uint8Array) {
  return Buffer.from(bytes).toString('base64');
}

function formatTime(microseconds: bigint): string {
  const seconds = microseconds / 1_000_000n;
  const clock = [seconds / 3_600n, (seconds / 60n) % 60n, seconds % 60n]
    .map((part) => part.toString().padStart(2, '0')).join(':');
  const fraction = (microseconds % 1_000_000n).toString().padStart(6, '0').replace(/0+$/, '');
  return fraction ? `${clock}.${fraction}` : clock;
}

// Keep the wire adapter compatible with SQL releases that predate spatial types.
type SpatialValue = { readonly kind: 'geometry' | 'geography'; readonly srid: number; readonly bytes: Uint8Array };

export function sqlJsonValue(value: SqlValue | SpatialValue): JsonValue {
  if (typeof value === 'number' && !Number.isFinite(value)) return String(value);
  if (value === null || typeof value !== 'object') {
    return typeof value === 'bigint' ? value.toString() : value;
  }
  switch (value.kind) {
    case 'decimal':
      return formatDecimal(value);
    case 'date':
      return formatDate(value);
    case 'timestamp':
      return formatTimestamp(value).replace(/Z$/, '') + (value.withTimeZone ? 'Z' : '');
    case 'time':
      return formatTime(value.microseconds);
    case 'interval':
      return formatInterval(value);
    case 'binary':
      return { encoding: 'base64', data: base64(value.bytes) };
    case 'geometry':
    case 'geography':
      return { kind: value.kind, srid: value.srid, encoding: 'wkb-base64', data: base64(value.bytes) };
    case 'variant':
      return { encoding: 'iceberg-variant', metadata: base64(value.metadata), data: base64(value.value) };
    case 'struct':
      return Object.fromEntries(Object.entries(value.fields).map(([key, item]) => [key, sqlJsonValue(item)]));
    case 'list':
      return value.elements.map(sqlJsonValue);
    case 'map':
      return { entries: value.entries.map(([key, item]) => [sqlJsonValue(key), sqlJsonValue(item)]) };
    case 'file':
      return {
        uri: value.uri,
        offset: value.offset?.toString() ?? null,
        size: value.size?.toString() ?? null,
        content_type: value.content_type,
        checksum: value.checksum,
        inline: sqlJsonValue(value.inline),
      };
  }
}
