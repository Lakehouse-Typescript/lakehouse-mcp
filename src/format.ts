import type { CallToolResult } from '@modelcontextprotocol/server';
import { ResponseSizeError } from './error-definitions.js';


export { ResponseSizeError } from './error-definitions.js';

export type JsonValue = null | boolean | number | string | JsonValue[] | { [key: string]: JsonValue };

function jsonValue(value: unknown, seen: WeakSet<object>): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') {
    return value;
  }
  if (typeof value === 'bigint') {
    return value.toString();
  }
  if (typeof value === 'number') {
    return Number.isFinite(value) ? value : String(value);
  }
  if (typeof value === 'undefined') {
    return null;
  }
  if (typeof value === 'function' || typeof value === 'symbol') {
    return String(value);
  }
  if (value instanceof ResponseRows) return value.items;
  if (value instanceof Date) {
    return value.toISOString();
  }
  if (value instanceof Uint8Array) {
    return { encoding: 'base64', data: Buffer.from(value).toString('base64') };
  }
  if (typeof value !== 'object') {
    return String(value);
  }
  if (seen.has(value)) {
    return '[Circular]';
  }
  seen.add(value);

  let result: JsonValue;
  if (Array.isArray(value)) {
    result = value.map((item) => jsonValue(item, seen));
  } else if (value instanceof Map) {
    result = {
      entries: Array.from(value, ([key, item]) => {
        return [jsonValue(key, seen), jsonValue(item, seen)];
      }),
    };
  } else if (value instanceof Set) {
    result = Array.from(value, (item) => jsonValue(item, seen));
  } else {
    result = Object.fromEntries(
      Object.entries(value).map(([key, item]) => [
        key,
        jsonValue(item, seen),
      ]),
    );
  }
  seen.delete(value);
  return result;
}

function asRecord(value: unknown): Record<string, unknown> {
  if (value && typeof value === 'object' && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return { data: value };
}

// Normalize each row once while enforcing the streaming budget. The final
// envelope check also covers column metadata and the formatted text copy.
export class ResponseRows {
  readonly items: JsonValue[] = [];
  readonly #seen = new WeakSet<object>();
  readonly #maxBytes: number;
  #bytes = 0;

  constructor(maxBytes: number) {
    this.#maxBytes = maxBytes;
  }

  get length(): number {
    return this.items.length;
  }

  push(value: unknown): void {
    this.pushJson(jsonValue(value, this.#seen));
  }

  pushJson(item: JsonValue): void {
    const json = JSON.stringify(item);
    this.#bytes += Buffer.byteLength(json, 'utf8');
    if (this.#bytes > this.#maxBytes) {
      throw new ResponseSizeError(this.#maxBytes);
    }
    this.items.push(item);
  }
}

export class ArrowPayload {
  readonly mimeType = 'application/vnd.apache.arrow.stream';
  readonly encoding = 'base64';
  readonly data: string;

  constructor(bytes: Uint8Array) {
    this.data = Buffer.from(bytes).toString('base64');
  }
}

export function successResult(data: unknown, maxBytes: number): CallToolResult {
  const structuredContent = asRecord(jsonValue(data, new WeakSet()));
  // Send binary content once. Text clients get the schema and a pointer to the IPC stream.
  const summary = data && typeof data === 'object' && 'arrow' in data && data.arrow instanceof ArrowPayload
    ? { ...structuredContent, arrow: { ...data.arrow, data: 'See structuredContent.arrow.data' } }
    : structuredContent;
  const text = JSON.stringify(summary, null, 2);
  const response = {
    content: [{ type: 'text' as const, text }],
    structuredContent,
  };
  if (Buffer.byteLength(JSON.stringify(response), 'utf8') > maxBytes) {
    throw new ResponseSizeError(maxBytes);
  }
  return response;
}

export function safeErrorMessage(
  error: unknown,
  secrets: readonly string[],
): string {
  const raw = error instanceof Error
    ? `${error.name}: ${error.message}`
    : String(error);
  let message = raw;
  for (const secret of secrets) {
    if (secret) {
      message = message.split(secret).join('[redacted]');
    }
  }
  return message.slice(0, 2_000);
}

export function errorResult(
  error: unknown,
  secrets: readonly string[],
  maxBytes: number,
): CallToolResult {
  let message = safeErrorMessage(error, secrets);
  while (true) {
    const response: CallToolResult = {
      content: [{ type: 'text', text: message }],
      structuredContent: { error: message },
      isError: true,
    };
    if (Buffer.byteLength(JSON.stringify(response), 'utf8') <= maxBytes) {
      return response;
    }
    if (message.length === 0) {
      const fallback = 'The request failed.';
      return {
        content: [{ type: 'text', text: fallback }],
        structuredContent: { error: fallback },
        isError: true,
      };
    }
    message = message.slice(0, Math.floor(message.length / 2));
  }
}
